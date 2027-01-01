// SPDX-License-Identifier: MIT
// Tests for ParquetFile::hidden_mask (RowMask bitmap deletion vectors):
// alternating deletes, overlapping ranges+masks, count-only summaries without page reads,
// nested text columns, multi-file & shared masks, page-reuse isolation, errors, cancellation,
// and concurrent execution.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "check.h"
#include "parquet/file.h"
#include "parquet_files.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
constexpr uint64_t MiB = 1 << 20;

struct MemoryOutput final : OutputFile {
  std::vector<std::byte> bytes;
  void Write(std::span<const std::byte> data, const CancelToken&) override {
    bytes.insert(bytes.end(), data.begin(), data.end());
  }
  void Finish(const CancelToken&) override {}
  void Abandon() noexcept override {}
};

// In-memory RandomAccessFile that counts body reads (reads outside the tail footer).
class CountingFile final : public RandomAccessFile {
 public:
  CountingFile(std::vector<std::byte> bytes, std::string name) : bytes_(std::move(bytes)), name_(std::move(name)) {}
  uint64_t size() const override { return bytes_.size(); }
  std::string name() const override { return name_; }
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> out, const CancelToken&) override {
    if (offset + out.size() > bytes_.size()) throw EngineError(ErrorCode::IO, "read past end");
    if (offset + out.size() < bytes_.size()) body_reads.fetch_add(1, std::memory_order_relaxed);
    std::memcpy(out.data(), bytes_.data() + offset, out.size());
    return out.size();
  }
  std::atomic<uint64_t> body_reads{0};

 private:
  std::vector<std::byte> bytes_;
  std::string name_;
};

// Predicate-driven RowMask that verifies every contract invariant on every call,
// and writes garbage into trailing bits past `end - begin` to ensure Quixote ignores them.
class FnMask final : public RowMask {
 public:
  FnMask(uint64_t file_rows, std::function<bool(uint64_t)> hidden, bool provide_count = true)
      : file_rows_(file_rows), hidden_(std::move(hidden)), provide_count_(provide_count) {}

  void Mark(uint64_t begin, uint64_t end, std::span<uint64_t> words) const override {
    mark_calls.fetch_add(1, std::memory_order_relaxed);
    CHECK(begin < end && end <= file_rows_);
    CHECK((begin % 64) == 0);
    const size_t want_words = static_cast<size_t>((end - begin + 63) / 64);
    CHECK(words.size() == want_words);
    for (uint64_t w : words) CHECK(w == 0);
    for (uint64_t r = begin; r < end; ++r) {
      if (hidden_(r)) {
        const uint64_t i = r - begin;
        words[i / 64] |= uint64_t{1} << (i % 64);
      }
    }
    // Set trailing bits past `end - begin` to verify the engine ignores them.
    if (const unsigned tail = static_cast<unsigned>((end - begin) % 64))
      words.back() |= UINT64_MAX << tail;
  }

  std::optional<uint64_t> Count(uint64_t begin, uint64_t end) const override {
    count_calls.fetch_add(1, std::memory_order_relaxed);
    CHECK(begin <= end && end <= file_rows_);
    if (!provide_count_) return std::nullopt;
    uint64_t n = 0;
    for (uint64_t r = begin; r < end; ++r) n += hidden_(r);
    return n;
  }

  mutable std::atomic<uint64_t> mark_calls{0};
  mutable std::atomic<uint64_t> count_calls{0};

 private:
  uint64_t file_rows_;
  std::function<bool(uint64_t)> hidden_;
  bool provide_count_;
};

// Write a multi-row-group Parquet fixture with int, nullable int, text (with uncastable rows), and list<varchar>.
std::vector<std::byte> MakeFixture(Session& session, int64_t start_id, int64_t rows, int64_t rg_rows = 2000) {
  auto out = std::make_shared<MemoryOutput>();
  const std::string sql =
      "SELECT " + std::to_string(start_id) + " + range AS id, "
      "CASE WHEN range % 7 = 0 THEN NULL ELSE (" + std::to_string(start_id) + " + range) * 3 END AS opt_v, "
      "CASE WHEN range % 2 = 1 THEN 'bad_' || CAST(range AS VARCHAR) ELSE CAST(range AS VARCHAR) END AS txt, "
      "CASE WHEN range % 5 = 0 THEN NULL ELSE ['a_' || CAST(range AS VARCHAR), 'b_' || CAST(range AS VARCHAR)] END AS tags "
      "FROM range(0, " + std::to_string(rows) + ")";
  (void)WriteParquet(session.Sql(sql), out,
                     {.compression = ParquetCompression::Snappy, .row_group_rows = static_cast<uint32_t>(rg_rows),
                      .page_rows = 500});
  return std::move(out->bytes);
}

std::vector<std::byte> MakeEmptyFixture(Session& session) {
  auto out = std::make_shared<MemoryOutput>();
  (void)WriteParquet(
      session.Sql("SELECT CAST(NULL AS BIGINT) AS id, CAST(NULL AS BIGINT) AS opt_v, "
                  "CAST(NULL AS VARCHAR) AS txt, CAST(NULL AS VARCHAR[]) AS tags WHERE false"),
      out);
  return std::move(out->bytes);
}

std::vector<std::string> RowsOf(const Table& table) { return Rows(table); }

// In-memory parquet_scan::File so ScanInParts can pass a smaller range_rows threshold
// without disk I/O and with IsSlow() == false (matching MemoryFile).
class InMemoryScanFile final : public detail::parquet_scan::File {
 public:
  InMemoryScanFile(std::shared_ptr<const std::vector<std::byte>> bytes, std::string name)
      : bytes_(std::move(bytes)), name_(std::move(name)) {}
  int64_t size() const override { return static_cast<int64_t>(bytes_->size()); }
  std::string_view path() const override { return name_; }
  bool CanReadAvailable() const noexcept override { return true; }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> out) const override {
    Read(offset, out);
    return out.size();
  }
  void Read(int64_t offset, std::span<std::byte> out) const override {
    if (offset < 0 || static_cast<uint64_t>(offset) + out.size() > bytes_->size())
      throw EngineError(ErrorCode::IO, "read past end");
    std::memcpy(out.data(), bytes_->data() + offset, out.size());
  }

 private:
  std::shared_ptr<const std::vector<std::byte>> bytes_;
  std::string name_;
};

// ScanParquet over one in-memory buffer with a smaller row-range split threshold so split
// row-group execution (ParquetScan.RowRange) is exercised on small test fixtures.
Query ScanInParts(const Session& session, std::shared_ptr<const std::vector<std::byte>> bytes, std::string name,
                  std::vector<RowRange> hidden, std::shared_ptr<const RowMask> mask, uint32_t range_rows) {
  using namespace detail;
  auto file = std::make_shared<InMemoryScanFile>(std::move(bytes), std::move(name));
  return QueryAccess::Make(
      session,
      std::make_shared<Input>(parquet_scan::MakeScan(
          {{.file = std::move(file), .hidden = std::move(hidden), .hidden_mask = std::move(mask)}},
          RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), std::nullopt, range_rows)));
}

size_t SplitSpanCount(const QueryProfile& profile) {
  return static_cast<size_t>(std::ranges::count_if(
      profile.spans, [](const auto& s) { return s.name == "ParquetScan.RowRange"; }));
}

template <class F>
void ExpectError(ErrorCode code, std::string_view needle, F&& fn) {
  try {
    fn();
  } catch (const EngineError& e) {
    CHECK(e.code() == code);
    if (!needle.empty()) CHECK(std::string_view(e.what()).find(needle) != std::string_view::npos);
    return;
  }
  throw std::runtime_error("expected EngineError");
}

// 1. Alternating deletes (issue #1213 primary workload), both with Count() and with Count() returning nullopt,
//    verifying count(*) skips page reads, hidden bad rows never throw, nested text works, and profiles match.
void AlternatingDeletesAndSummaries() {
  auto rt = MakeTestRuntime({4, 2, 128 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 12'000;  // 6 row groups of 2,000 rows (non-multiple-of-64 RG boundaries!).
  auto bytes = MakeFixture(session, 0, kRows, 2000);
  auto ref_file = std::make_shared<CountingFile>(bytes, "ref.parquet");
  session.RegisterQuery("ref", ScanParquet(session, {{.file = ref_file}}));

  for (bool provide_count : {true, false}) {
    auto cfile = std::make_shared<CountingFile>(bytes, "alt.parquet");
    auto mask = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r & 1) == 1; }, provide_count);
    session.RegisterQuery("alt", ScanParquet(session, {{.file = cfile, .hidden_mask = mask}}));

    // count(*) and count(id) (non-null column) must answer from metadata + RowMask with ZERO body page reads!
    cfile->body_reads = 0;
    const auto cnt = session.Sql("SELECT count(*), count(id) FROM alt").Collect();
    CHECK(RowsOf(cnt) == std::vector<std::string>{"6000|6000"});
    CHECK(cfile->body_reads.load() == 0);
    if (provide_count) CHECK(mask->count_calls.load() > 0 && mask->mark_calls.load() == 0);
    else CHECK(mask->mark_calls.load() > 0);

    // count(*) with a profile reports 6000 visible rows, never 12000.
    const auto pcnt = session.Sql("SELECT count(*) FROM alt").Collect({.profile = true});
    CHECK(RowsOf(pcnt) == std::vector<std::string>{"6000"});
    const auto prof = pcnt.profile();
    CHECK(prof.has_value());
    bool saw_scan = false;
    for (const auto& op : prof->operators) {
      if (op.name.find("ParquetScan") != std::string::npos) {
        saw_scan = true;
        CHECK(op.rows_in == 6000 && op.rows_out == 6000);
      }
    }
    CHECK(saw_scan);

    // Mixed-null count(opt_v), independent min/max (without SUM so summaries are eligible),
    // filters, uncastable hidden rows, ORDER BY LIMIT, and nested list<varchar>.
    const char* queries[]{
        "SELECT count(opt_v) FROM alt",
        "SELECT min(id), max(id) FROM alt",
        "SELECT count(*), count(opt_v), min(id), max(id), sum(id), sum(opt_v) FROM alt",
        "SELECT count(*), sum(CAST(txt AS BIGINT)) FROM alt WHERE CAST(txt AS BIGINT) >= 4000",
        "SELECT id, txt FROM alt WHERE id BETWEEN 1995 AND 2010 ORDER BY id",
        "SELECT id FROM alt ORDER BY id DESC LIMIT 10",
        "SELECT count(*), sum(list_length(tags)) FROM alt WHERE tags IS NOT NULL",
        "SELECT id % 13 AS k, count(*), sum(id) FROM alt GROUP BY k ORDER BY k",
    };
    const char* ref_queries[]{
        "SELECT count(opt_v) FROM ref WHERE id % 2 = 0",
        "SELECT min(id), max(id) FROM ref WHERE id % 2 = 0",
        "SELECT count(*), count(opt_v), min(id), max(id), sum(id), sum(opt_v) FROM ref WHERE id % 2 = 0",
        "SELECT count(*), sum(CAST(txt AS BIGINT)) FROM ref WHERE id % 2 = 0 AND CAST(txt AS BIGINT) >= 4000",
        "SELECT id, txt FROM ref WHERE id % 2 = 0 AND id BETWEEN 1995 AND 2010 ORDER BY id",
        "SELECT id FROM ref WHERE id % 2 = 0 ORDER BY id DESC LIMIT 10",
        "SELECT count(*), sum(list_length(tags)) FROM ref WHERE id % 2 = 0 AND tags IS NOT NULL",
        "SELECT id % 13 AS k, count(*), sum(id) FROM ref WHERE id % 2 = 0 GROUP BY k ORDER BY k",
    };
    for (size_t i = 0; i < std::size(queries); ++i)
      CHECK(RowsOf(session.Sql(queries[i]).Collect()) == RowsOf(session.Sql(ref_queries[i]).Collect()));
  }

  // Planning/optimization (including EstimateScan null-count scaling on a join with positive null counts)
  // must NEVER invoke RowMask::Mark or RowMask::Count.
  auto plan_mask = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r & 1) == 1; }, true);
  session.RegisterQuery("plan_only", ScanParquet(session, {{.file = ref_file, .hidden_mask = plan_mask}}));
  auto planned_join = session.Sql(
      "SELECT sum(a.id) FROM plan_only a JOIN (SELECT 10 AS k) b ON a.id = b.k WHERE a.opt_v IS NOT NULL");
  CHECK(plan_mask->mark_calls.load() == 0 && plan_mask->count_calls.load() == 0);
  CHECK(RowsOf(planned_join.Collect()) == std::vector<std::string>{"10"});
}

// 2. Overlapping explicit `hidden` ranges + `hidden_mask`, plus multi-file scan mixing ranges, masks,
//    both overlapping, an empty 0-row file with a mask, and two files sharing the same RowMask.
void OverlappingRangesAndMultiFile() {
  auto rt = MakeTestRuntime({4, 2, 128 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 5000;
  auto b0 = MakeFixture(session, 0, kRows, 1000);
  auto b1 = MakeFixture(session, kRows, kRows, 1000);
  auto b2 = MakeFixture(session, 2 * kRows, kRows, 1000);
  auto b_empty = MakeEmptyFixture(session);
  auto b3 = MakeFixture(session, 3 * kRows, kRows, 1000);

  // Explicit ranges on file 2 overlap heavily with its mask (including an all-deleted RG [2000, 3000)).
  std::vector<RowRange> ranges0{{0, 65}, {999, 1003}, {4990, 5000}};
  std::vector<RowRange> ranges2{{0, 100}, {500, 1200}, {2000, 2600}, {4090, 4110}};
  auto mask_fn = [](uint64_t r) {
    return (r % 3 == 0) || (r >= 950 && r < 1250) || (r >= 2400 && r < 3000) || (r >= 4095 && r < 4105);
  };
  auto shared_mask = std::make_shared<FnMask>(kRows, mask_fn, true);
  auto no_count_mask = std::make_shared<FnMask>(kRows, mask_fn, false);
  // Empty 0-row file mask: MUST NEVER be called!
  struct NeverCalledMask final : RowMask {
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override { throw std::runtime_error("called on empty file"); }
    std::optional<uint64_t> Count(uint64_t, uint64_t) const override { throw std::runtime_error("counted empty file"); }
  };
  auto never_mask = std::make_shared<NeverCalledMask>();

  auto in_ranges = [](const std::vector<RowRange>& rs, uint64_t r) {
    for (const auto& [a, b] : rs) if (r >= a && r < b) return true;
    return false;
  };
  int64_t expected_visible = 0, expected_sum = 0, expected_nonnull_tags = 0;
  for (int64_t id = 0; id < 4 * kRows; ++id) {
    const int64_t f = id / kRows;
    const uint64_t local = static_cast<uint64_t>(id % kRows);
    bool hid = false;
    if (f == 0) hid = in_ranges(ranges0, local);
    else if (f == 1) hid = mask_fn(local);
    else if (f == 2) hid = in_ranges(ranges2, local) || mask_fn(local);
    else if (f == 3) hid = mask_fn(local);
    if (!hid) {
      ++expected_visible;
      expected_sum += id;
      if (local % 5 != 0) ++expected_nonnull_tags;
    }
  }
  const std::string want_nested =
      std::to_string(expected_nonnull_tags) + "|" + std::to_string(expected_nonnull_tags * 2);

  for (const auto& m : {shared_mask, no_count_mask}) {
    std::vector<ParquetFile> files{
        {.file = std::make_shared<CountingFile>(b0, "f0.parquet"), .hidden = ranges0},
        {.file = std::make_shared<CountingFile>(b1, "f1.parquet"), .hidden_mask = m},
        {.file = std::make_shared<CountingFile>(b2, "f2.parquet"), .hidden = ranges2, .hidden_mask = m},
        {.file = std::make_shared<CountingFile>(b_empty, "empty.parquet"), .hidden_mask = never_mask},
        {.file = std::make_shared<CountingFile>(b3, "f3.parquet"), .hidden_mask = m},
    };
    session.RegisterQuery("multi", ScanParquet(session, std::move(files)));

    // Standalone count(*) & count(id) (exercises gap splitting across overlapping ranges + masks!).
    const auto cnt = session.Sql("SELECT count(*), count(id) FROM multi").Collect();
    CHECK(RowsOf(cnt) == std::vector<std::string>{std::to_string(expected_visible) + "|" + std::to_string(expected_visible)});

    // Full scan sum & count must agree exactly with the reference calculation.
    const auto sums = session.Sql("SELECT count(*), sum(id) FROM multi").Collect();
    CHECK(RowsOf(sums) == std::vector<std::string>{std::to_string(expected_visible) + "|" + std::to_string(expected_sum)});

    // Nested column over overlapping ranges + masks: assert exact visible non-null count and list length sum.
    const auto nested = session.Sql("SELECT count(*), sum(list_length(tags)) FROM multi WHERE tags IS NOT NULL").Collect();
    CHECK(RowsOf(nested) == std::vector<std::string>{want_nested});
  }
}

// 3. ReusePagesWith isolation: flat local-file grouped semi-join self-join (the exact shape
//    ReuseGroupedProbePages recognizes, with both joins filtering on the same sparse key column)
//    must allow page/row reuse for identical masks and forbid it for different masks.
void SelfJoinDifferentMasks() {
  auto rt = MakeTestRuntime({4, 2, 128 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 8192;
  const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
  const auto path = std::filesystem::temp_directory_path() /
      ("quixote_hidden_mask_reuse_" + std::to_string(stamp) + ".parquet");
  struct RemoveFile {
    std::filesystem::path p;
    ~RemoveFile() { std::error_code ec; std::filesystem::remove(p, ec); }
  } guard{path};
  // Odd modulus 509 ensures every key value `k` appears at both even and odd row positions,
  // while the small sparse key set {0, 100, 200, 300, 400} qualifies for SelectedRows replay.
  (void)WriteParquet(
      session.Sql("SELECT range AS id, range % 509 AS k, range + 1 AS v FROM range(0, " + std::to_string(kRows) + ")"),
      path.string(), {.compression = ParquetCompression::Snappy, .row_group_rows = 2048, .page_rows = 512});

  auto hide_odd = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r & 1) == 1; });
  auto hide_even = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r & 1) == 0; });
  const auto keys = session.Sql("SELECT range * 100 AS k FROM range(0, 5)");

  // Build the exact grouped-probe join shape that triggers ReuseGroupedProbePages and SelectedRows
  // replay on a local flat file: both joins filter on the same sparse stored key column `k` and
  // project the same non-string columns `{k, v}`.
  const auto run_reuse_shape = [&](const std::shared_ptr<const RowMask>& left_mask,
                                   const std::shared_ptr<const RowMask>& right_mask) {
    auto left = ScanParquet(session, {{.path = path.string(), .hidden_mask = left_mask}});
    auto right = ScanParquet(session, {{.path = path.string(), .hidden_mask = right_mask}});
    auto grouped = right.Join(keys, {"k"}, {"k"}, JoinType::LeftSemi)
                        .GroupBy({Col("k")}, {Col("v").Sum().Alias("sv")});
    return left.Join(grouped, {"k"}, {"k"}, JoinType::Inner)
               .GroupBy({}, {Col("v").Count().Alias("c"), Col("v").Sum().Alias("s")})
               .Collect();
  };

  session.RegisterQuery("ref_flat", ScanParquet(session, {{.path = path.string()}}));
  const auto ref_sql = [&](const char* left_pred, const char* right_pred) {
    return RowsOf(session.Sql(
        std::string("SELECT count(*), sum(a.v) FROM ref_flat a "
                    "JOIN (SELECT b.k FROM ref_flat b WHERE ") +
        right_pred + " AND b.k IN (0, 100, 200, 300, 400) GROUP BY b.k) g ON a.k = g.k WHERE " + left_pred)
                      .Collect());
  };

  // Same mask pointer on both sides (ReusePagesWith / SelectedRows replay allowed).
  const auto want_even_even = ref_sql("a.id % 2 = 0", "b.id % 2 = 0");
  CHECK(RowsOf(run_reuse_shape(hide_odd, hide_odd)) == want_even_even);

  // Different masks on the two sides: right keeps even rows (emitting all 5 keys), while left
  // keeps odd rows (different `v` values for those same 5 keys). If ReusePagesWith ignored mask
  // identity, left would replay right's even rows and match `want_even_even` instead of `want_odd_even`.
  const auto want_odd_even = ref_sql("a.id % 2 = 1", "b.id % 2 = 0");
  CHECK(want_odd_even != want_even_even);
  CHECK(RowsOf(run_reuse_shape(hide_even, hide_odd)) == want_odd_even);

  const auto want_even_odd = ref_sql("a.id % 2 = 0", "b.id % 2 = 1");
  CHECK(RowsOf(run_reuse_shape(hide_odd, hide_even)) == want_even_odd);
}

// 4. Error propagation: throwing in Mark, Count, on the 3rd call, ResourceLimit inside SelectPages,
//    invalid Count > end - begin, and mismatched Count vs Mark (no crash).
void ErrorsAndValidation() {
  auto rt = MakeTestRuntime({2, 2, 128 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 6000;
  auto bytes = MakeFixture(session, 0, kRows, 1000);
  auto f = MemoryFile(bytes, std::make_shared<std::vector<std::byte>>(bytes), "err.parquet");

  // 4a. Mark throws EngineError::Invalid.
  struct ThrowMark final : RowMask {
    ErrorCode code;
    std::string msg;
    ThrowMark(ErrorCode c, std::string m) : code(c), msg(std::move(m)) {}
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override { throw EngineError(code, msg); }
  };
  session.RegisterQuery("tm", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<ThrowMark>(ErrorCode::Invalid, "mark boom")}}));
  ExpectError(ErrorCode::Invalid, "mark boom", [&] { (void)session.Sql("SELECT sum(id) FROM tm").Collect(); });

  // 4b. Mark throws ResourceLimit -> must NOT be swallowed.
  session.RegisterQuery("tm_rl", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<ThrowMark>(ErrorCode::ResourceLimit, "mark rl")}}));
  ExpectError(ErrorCode::ResourceLimit, "mark rl", [&] { (void)session.Sql("SELECT sum(id) FROM tm_rl").Collect(); });

  // 4c. Count throws Invalid and ResourceLimit (including during profiled runtime-filter SelectPages).
  struct ThrowCount final : RowMask {
    ErrorCode code;
    std::string msg;
    ThrowCount(ErrorCode c, std::string m) : code(c), msg(std::move(m)) {}
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override {}
    std::optional<uint64_t> Count(uint64_t, uint64_t) const override { throw EngineError(code, msg); }
  };
  session.RegisterQuery("tc", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<ThrowCount>(ErrorCode::Invalid, "count boom")}}));
  ExpectError(ErrorCode::Invalid, "count boom", [&] { (void)session.Sql("SELECT count(*) FROM tc").Collect(); });

  session.RegisterQuery("tc_rl", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<ThrowCount>(ErrorCode::ResourceLimit, "count rl")}}));
  ExpectError(ErrorCode::ResourceLimit, "count rl", [&] {
    (void)session.Sql("SELECT count(*) FROM tc_rl").Collect({.profile = true});
  });
  // Also trigger SelectPages with a join runtime filter + profiling enabled, throwing ONLY on
  // the first Count call so that swallowing the ResourceLimit inside SelectPages would let the query succeed.
  struct ThrowFirstCountOnly final : RowMask {
    mutable std::atomic<int> calls{0};
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override {}
    std::optional<uint64_t> Count(uint64_t, uint64_t) const override {
      if (calls.fetch_add(1, std::memory_order_relaxed) == 0)
        throw EngineError(ErrorCode::ResourceLimit, "select pages rl");
      return 0;
    }
  };
  auto one_rg = MakeFixture(session, 0, 2000, 2000);
  auto f_one = MemoryFile(one_rg, std::make_shared<std::vector<std::byte>>(one_rg), "one_rg.parquet");
  auto sp_mask = std::make_shared<ThrowFirstCountOnly>();
  session.RegisterQuery("tc_sp", ScanParquet(session, {{.file = f_one, .hidden_mask = sp_mask}}));
  ExpectError(ErrorCode::ResourceLimit, "select pages rl", [&] {
    (void)session.Sql("SELECT sum(a.id) FROM tc_sp a JOIN (SELECT 10 AS k) b ON a.id = b.k")
        .Collect({.max_contexts = 1, .profile = true});
  });
  CHECK(sp_mask->calls.load() == 1);

  // 4d. Count returning > end - begin fails with ErrorCode::Invalid.
  struct BadCount final : RowMask {
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override {}
    std::optional<uint64_t> Count(uint64_t b, uint64_t e) const override { return (e - b) + 1; }
  };
  session.RegisterQuery("bc", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<BadCount>()}}));
  ExpectError(ErrorCode::Invalid, "RowMask::Count", [&] { (void)session.Sql("SELECT count(*) FROM bc").Collect(); });

  // 4e. Throw on the 3rd Mark call (with single-threaded deterministic progression).
  struct ThirdCallThrows final : RowMask {
    mutable std::atomic<int> calls{0};
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override {
      if (calls.fetch_add(1, std::memory_order_relaxed) == 2)
        throw EngineError(ErrorCode::Invalid, "third call boom");
    }
  };
  session.RegisterQuery("third", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<ThirdCallThrows>()}}));
  ExpectError(ErrorCode::Invalid, "third call boom", [&] { (void)session.Sql("SELECT sum(id) FROM third").Collect({{}, 1}); });

  // 4f. Disagreement between Count and Mark must NOT crash.
  struct DisagreeMask final : RowMask {
    bool hide_in_mark;
    explicit DisagreeMask(bool h) : hide_in_mark(h) {}
    void Mark(uint64_t, uint64_t, std::span<uint64_t> words) const override {
      if (hide_in_mark) std::fill(words.begin(), words.end(), UINT64_MAX);
    }
    std::optional<uint64_t> Count(uint64_t b, uint64_t e) const override { return hide_in_mark ? 0 : (e - b); }
  };
  session.RegisterQuery("dis1", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<DisagreeMask>(true)}}));
  session.RegisterQuery("dis2", ScanParquet(session, {{.file = f, .hidden_mask = std::make_shared<DisagreeMask>(false)}}));
  (void)session.Sql("SELECT count(*), sum(id) FROM dis1").Collect();
  (void)session.Sql("SELECT count(*), sum(id) FROM dis2").Collect();
  (void)session.Sql("SELECT count(*) FROM dis1").Collect();
  (void)session.Sql("SELECT count(*) FROM dis2").Collect();
}

// 5. Cancellation while Mark runs, and multi-threaded concurrent queries sharing one RowMask (for TSan).
void CancelAndConcurrentStress() {
  auto rt = MakeTestRuntime({8, 4, 256 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 8000;
  auto bytes = MakeFixture(session, 0, kRows, 1000);
  auto f = MemoryFile(bytes, std::make_shared<std::vector<std::byte>>(bytes), "conc.parquet");

  // 5a. Cancel while Mark is running.
  std::latch entered{1};
  std::latch release{1};
  struct BlockingMask final : RowMask {
    std::latch& entered;
    std::latch& release;
    mutable std::atomic<bool> first{true};
    BlockingMask(std::latch& e, std::latch& r) : entered(e), release(r) {}
    void Mark(uint64_t, uint64_t, std::span<uint64_t>) const override {
      if (first.exchange(false, std::memory_order_acq_rel)) {
        entered.count_down();
        release.wait();
      }
    }
  };
  auto cancel_session = std::make_unique<Session>(rt, 64 * MiB);
  cancel_session->RegisterQuery("blk", ScanParquet(*cancel_session, {{.file = f, .hidden_mask = std::make_shared<BlockingMask>(entered, release)}}));
  std::thread canceller([&] {
    entered.wait();
    cancel_session->Cancel();
    release.count_down();
  });
  ExpectError(ErrorCode::Cancelled, "", [&] { (void)cancel_session->Sql("SELECT sum(id) FROM blk").Collect(); });
  canceller.join();

  // 5b. Cancellation interrupts long bitmap walks (> 4096-row windows) in both CountMasks and NextVisible.
  {
    constexpr int64_t kBig = 100'000;
    auto big_out = std::make_shared<MemoryOutput>();
    (void)WriteParquet(session.Sql("SELECT range AS id FROM range(0, " + std::to_string(kBig) + ")"), big_out,
                       {.compression = ParquetCompression::Uncompressed, .row_group_rows = static_cast<uint32_t>(kBig)});
    auto f_big = MemoryFile(big_out->bytes, std::make_shared<std::vector<std::byte>>(big_out->bytes), "big.parquet");
    struct CancelOnSecondMark final : RowMask {
      Session* target;
      mutable std::atomic<uint64_t> calls{0};
      explicit CancelOnSecondMark(Session* s) : target(s) {}
      void Mark(uint64_t, uint64_t, std::span<uint64_t> words) const override {
        if (calls.fetch_add(1, std::memory_order_relaxed) == 1) target->Cancel();
        std::fill(words.begin(), words.end(), UINT64_MAX);  // all hidden so NextVisible keeps walking windows
      }
    };
    // CountMasks fallback (Count returns nullopt -> would take 25 windows unless interrupted at call 2).
    {
      Session s(rt, 64 * MiB);
      auto m = std::make_shared<CancelOnSecondMark>(&s);
      s.RegisterQuery("big", ScanParquet(s, {{.file = f_big, .hidden_mask = m}}));
      ExpectError(ErrorCode::Cancelled, "", [&] { (void)s.Sql("SELECT count(*) FROM big").Collect({.max_contexts = 1}); });
      CHECK(m->calls.load() == 2);
    }
    // NextVisible walk across all-hidden windows (would take 25 windows unless interrupted at call 2).
    {
      Session s(rt, 64 * MiB);
      auto m = std::make_shared<CancelOnSecondMark>(&s);
      s.RegisterQuery("big", ScanParquet(s, {{.file = f_big, .hidden_mask = m}}));
      ExpectError(ErrorCode::Cancelled, "", [&] { (void)s.Sql("SELECT sum(id) FROM big").Collect({.max_contexts = 1}); });
      CHECK(m->calls.load() == 2);
    }
    // Consistent visible-all mask that records requested intervals and cancels on the Nth call
    // matching a minimum `begin` offset, ensuring initial NextVisible succeeds on row 0 before the
    // targeted Count walk runs.
    struct VisibleCancelMask final : RowMask {
      Session* target;
      uint64_t min_begin;
      uint64_t cancel_on_match;
      mutable std::mutex mu;
      mutable std::vector<std::pair<uint64_t, uint64_t>> intervals;
      mutable uint64_t matched{0};
      VisibleCancelMask(Session* s, uint64_t min_b, uint64_t on_match)
          : target(s), min_begin(min_b), cancel_on_match(on_match) {}
      void Mark(uint64_t begin, uint64_t end, std::span<uint64_t>) const override {
        bool cancel = false;
        {
          std::lock_guard lock(mu);
          intervals.emplace_back(begin, end);
          if (begin >= min_begin && ++matched == cancel_on_match) cancel = true;
        }
        if (cancel) target->Cancel();
      }
    };
    // NestedReader constructor Count walk on a nested column: row 0 is visible so NextVisible returns
    // immediately after one [0, 4096) probe; NestedReader's Count(0, 100000) then walks chunks starting
    // at 0 and must stop as soon as the 2nd Count chunk (begin >= 4096) cancels the session.
    {
      auto nested_out = std::make_shared<MemoryOutput>();
      (void)WriteParquet(
          session.Sql("SELECT range AS id, ['v_' || CAST(range AS VARCHAR)] AS tags FROM range(0, " +
                      std::to_string(kBig) + ")"),
          nested_out, {.compression = ParquetCompression::Uncompressed, .row_group_rows = static_cast<uint32_t>(kBig)});
      auto f_nested = MemoryFile(nested_out->bytes, std::make_shared<std::vector<std::byte>>(nested_out->bytes),
                                 "big_nested.parquet");
      Session s(rt, 64 * MiB);
      auto m = std::make_shared<VisibleCancelMask>(&s, 4096, 1);
      s.RegisterQuery("nested_big", ScanParquet(s, {{.file = f_nested, .hidden_mask = m}}));
      ExpectError(ErrorCode::Cancelled, "",
                  [&] { (void)s.Sql("SELECT count(list_length(tags)) FROM nested_big").Collect({.max_contexts = 1}); });
      CHECK(m->matched == 1);
      CHECK(m->intervals.size() >= 2);
      CHECK(m->intervals.size() <= 3);
      CHECK(m->intervals.back().first == 4096);
    }
    // SelectPages Count walk when runtime key filter prunes 20,000-row pages [20000, 40000)..[80000, 100000)
    // under profiling: row 0 is visible so NextVisible finishes in [0, 4096), and SelectPages must stop on
    // the 2nd chunk inside pruned page 1 rather than scanning the remaining pruned pages.
    {
      auto paged_out = std::make_shared<MemoryOutput>();
      (void)WriteParquet(
          session.Sql("SELECT range AS id, range * 2 AS v FROM range(0, " + std::to_string(kBig) + ")"), paged_out,
          {.compression = ParquetCompression::Uncompressed,
           .row_group_rows = static_cast<uint32_t>(kBig),
           .page_rows = 20'000});
      auto f_paged = MemoryFile(paged_out->bytes, std::make_shared<std::vector<std::byte>>(paged_out->bytes),
                                "big_paged.parquet");
      Session s(rt, 64 * MiB);
      // Pruned page 1 starts at row 20,000 (word-aligned begin = 19,968). Cancel on its 2nd chunk.
      auto m = std::make_shared<VisibleCancelMask>(&s, 19'968, 2);
      s.RegisterQuery("paged_big", ScanParquet(s, {{.file = f_paged, .hidden_mask = m}}));
      ExpectError(ErrorCode::Cancelled, "", [&] {
        (void)s.Sql("SELECT sum(b.v) FROM paged_big b JOIN (SELECT 0 AS id) p ON b.id = p.id")
            .Collect({.max_contexts = 1, .profile = true});
      });
      CHECK(m->matched == 2);
      CHECK(m->intervals.back().first >= 19'968);
      CHECK(m->intervals.back().second < 40'000);
    }
  }

  // 5c. Large single row group (> 4096 rows): multi-window cache refills with many explicit ranges +
  //     RowMask (exercising cursor.at progression), 10,000-row hidden run, and split execution.
  {
    constexpr int64_t kLarge = 20'000;
    auto large_bytes = std::make_shared<std::vector<std::byte>>(MakeFixture(session, 0, kLarge, kLarge));
    std::vector<RowRange> many_ranges;
    for (uint64_t r = 10; r + 3 < static_cast<uint64_t>(kLarge); r += 100) many_ranges.push_back({r, r + 3});
    auto large_mask = std::make_shared<FnMask>(
        kLarge, [](uint64_t r) { return (r >= 2000 && r < 12000) || (r % 11 == 0); }, true);
    session.RegisterQuery("large", ScanInParts(session, large_bytes, "large.parquet", many_ranges, large_mask, 2000));
    auto in_ranges = [&](uint64_t u) { return u >= 10 && ((u - 10) % 100) < 3 && (u - ((u - 10) % 100)) + 3 < kLarge; };
    int64_t want_c = 0, want_s = 0, want_t = 0;
    for (int64_t r = 0; r < kLarge; ++r) {
      const uint64_t u = static_cast<uint64_t>(r);
      if (in_ranges(u) || (u >= 2000 && u < 12000) || (u % 11 == 0)) continue;
      ++want_c;
      want_s += r;
      if (u % 5 != 0) ++want_t;
    }
    const auto split_tbl = session.Sql("SELECT count(*), sum(id) FROM large").Collect({.max_contexts = 4, .profile = true});
    CHECK(RowsOf(split_tbl) == std::vector<std::string>{std::to_string(want_c) + "|" + std::to_string(want_s)});
    const auto split_profile = split_tbl.profile();
    CHECK(split_profile.has_value());
    CHECK(SplitSpanCount(*split_profile) >= 2);
    uint64_t split_rows = 0;
    for (const auto& span : split_profile->spans)
      if (span.name == "ParquetScan.RowRange") split_rows += span.rows;
    CHECK(split_rows == static_cast<uint64_t>(want_c));
    CHECK(RowsOf(session.Sql("SELECT count(*), sum(list_length(tags)) FROM large WHERE tags IS NOT NULL")
                     .Collect({.max_contexts = 4})) ==
          std::vector<std::string>{std::to_string(want_t) + "|" + std::to_string(want_t * 2)});
  }

  // 5d. 8 threads running mixed queries concurrently against one shared RowMask + overlapping ranges.
  auto shared_mask = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r % 3) == 1 || (r >= 3000 && r < 4000); }, true);
  std::vector<RowRange> ranges{{0, 50}, {3500, 4200}};
  int64_t want_cnt = 0, want_sum = 0, want_tags = 0;
  for (int64_t r = 0; r < kRows; ++r) {
    const uint64_t u = static_cast<uint64_t>(r);
    if ((u < 50) || (u >= 3500 && u < 4200) || (u % 3 == 1) || (u >= 3000 && u < 4000)) continue;
    ++want_cnt;
    want_sum += r;
    if (u % 5 != 0) ++want_tags;
  }
  const std::string want = std::to_string(want_cnt) + "|" + std::to_string(want_sum);
  const std::string want_nested = std::to_string(want_tags) + "|" + std::to_string(want_tags * 2);

  std::vector<std::thread> threads;
  std::atomic<int> failures{0};
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&, t] {
      try {
        Session s(rt, 32 * MiB);
        s.RegisterQuery("t", ScanParquet(s, {{.file = f, .hidden = ranges, .hidden_mask = shared_mask}}));
        for (int iter = 0; iter < 5; ++iter) {
          if ((t + iter) % 3 == 0) {
            CHECK(RowsOf(s.Sql("SELECT count(*) FROM t").Collect()) == std::vector<std::string>{std::to_string(want_cnt)});
          } else if ((t + iter) % 3 == 1) {
            CHECK(RowsOf(s.Sql("SELECT count(*), sum(id) FROM t").Collect()) == std::vector<std::string>{want});
          } else {
            const auto res = s.Sql("SELECT count(*), sum(list_length(tags)) FROM t WHERE tags IS NOT NULL").Collect();
            CHECK(RowsOf(res) == std::vector<std::string>{want_nested});
          }
        }
      } catch (const std::exception& e) {
        std::cerr << "thread " << t << ": " << e.what() << '\n';
        failures.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK(failures.load() == 0);
}

// 6. Randomized equivalence: hide the exact same random set of rows once as explicit ranges,
//    once as a RowMask, and once split across both (including overlapping rows), and verify
//    identical results across filters, LIMIT, text columns, lists, split row groups, and threads.
void RandomRangeMaskEquivalence() {
  auto rt = MakeTestRuntime({4, 2, 128 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 12'000;  // 10,000-row split RG + 2,000-row RG (> 4096 cache window).
  auto bytes = std::make_shared<std::vector<std::byte>>(MakeFixture(session, 0, kRows, 10'000));

  auto to_ranges = [](const std::vector<uint8_t>& bits) {
    std::vector<RowRange> out;
    for (uint64_t i = 0; i < bits.size();) {
      if (!bits[i]) {
        ++i;
        continue;
      }
      uint64_t j = i + 1;
      while (j < bits.size() && bits[j]) ++j;
      out.push_back({i, j});
      i = j;
    }
    return out;
  };

  std::mt19937_64 rng(0x12132027ULL);
  for (int trial = 0; trial < 3; ++trial) {
    std::vector<uint8_t> all_hidden(kRows, 0);
    // Mix random singletons and bursty runs of varying lengths (1..600 rows).
    const int prob = trial == 0 ? 15 : (trial == 1 ? 50 : 80);
    for (int64_t i = 0; i < kRows; ++i) all_hidden[i] = (rng() % 100) < static_cast<uint64_t>(prob) ? 1 : 0;
    for (int burst = 0; burst < 12; ++burst) {
      const uint64_t start = rng() % kRows;
      const uint64_t len = 1 + (rng() % 600);
      const uint8_t val = (rng() & 1) ? 1 : 0;
      for (uint64_t i = start; i < std::min<uint64_t>(kRows, start + len); ++i) all_hidden[i] = val;
    }

    // Split hidden rows across ranges-only, mask-only, and both (overlapping) for the combined scan.
    std::vector<uint8_t> split_ranges_bits(kRows, 0), split_mask_bits(kRows, 0);
    for (int64_t i = 0; i < kRows; ++i) {
      if (!all_hidden[i]) continue;
      const uint64_t bucket = rng() % 3;
      if (bucket == 0 || bucket == 2) split_ranges_bits[i] = 1;
      if (bucket == 1 || bucket == 2) split_mask_bits[i] = 1;
    }

    const bool provide_count = (trial % 2) == 0;
    auto full_ranges = to_ranges(all_hidden);
    auto full_mask = std::make_shared<FnMask>(
        kRows, [all_hidden](uint64_t r) { return all_hidden[r] != 0; }, provide_count);
    auto part_ranges = to_ranges(split_ranges_bits);
    auto part_mask = std::make_shared<FnMask>(
        kRows, [split_mask_bits](uint64_t r) { return split_mask_bits[r] != 0; }, !provide_count);

    session.RegisterQuery("as_ranges", ScanInParts(session, bytes, "rand_equiv.parquet", full_ranges, {}, 2000));
    session.RegisterQuery("as_mask", ScanInParts(session, bytes, "rand_equiv.parquet", {}, full_mask, 2000));
    session.RegisterQuery("as_both", ScanInParts(session, bytes, "rand_equiv.parquet", part_ranges, part_mask, 2000));

    const char* templates[]{
        "SELECT count(*), count(id) FROM %s",
        "SELECT id, txt, list_length(tags) FROM %s WHERE opt_v IS NOT NULL AND id %% 5 < 3 ORDER BY id",
        "SELECT id, txt FROM %s WHERE txt LIKE '%%2%%' ORDER BY id DESC LIMIT 25",
        "SELECT id, txt, tags[1] FROM %s ORDER BY id LIMIT 40 OFFSET 15",
        "SELECT id %% 17 AS g, count(*), sum(id), count(opt_v), sum(list_length(tags)) FROM %s GROUP BY g ORDER BY g",
        "SELECT id, txt FROM %s WHERE id >= 2500 AND id < 8500 ORDER BY id LIMIT 10",
    };
    const ExecutionOptions opts{.max_contexts = 4, .profile = true};
    size_t mask_splits = 0, both_splits = 0;
    for (const char* tmpl : templates) {
      auto format = [&](const char* tbl) {
        std::string s = tmpl;
        const auto pos = s.find("%s");
        s.replace(pos, 2, tbl);
        for (size_t pp; (pp = s.find("%%")) != std::string::npos;) s.replace(pp, 2, "%");
        return s;
      };
      const auto t_ranges = session.Sql(format("as_ranges")).Collect(opts);
      const auto t_mask = session.Sql(format("as_mask")).Collect(opts);
      const auto t_both = session.Sql(format("as_both")).Collect(opts);
      CHECK(RowsOf(t_mask) == RowsOf(t_ranges));
      CHECK(RowsOf(t_both) == RowsOf(t_ranges));
      const auto p_mask = t_mask.profile();
      const auto p_both = t_both.profile();
      if (p_mask) mask_splits += SplitSpanCount(*p_mask);
      if (p_both) both_splits += SplitSpanCount(*p_both);
    }
    CHECK(mask_splits > 0);
    CHECK(both_splits > 0);
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"alternating deletes and summaries", AlternatingDeletesAndSummaries},
      {"overlapping ranges and multi-file", OverlappingRangesAndMultiFile},
      {"self-join different masks", SelfJoinDifferentMasks},
      {"errors and validation", ErrorsAndValidation},
      {"cancel and concurrent stress", CancelAndConcurrentStress},
      {"random range/mask equivalence", RandomRangeMaskEquivalence},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& e) {
      std::cerr << name << ": " << e.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
