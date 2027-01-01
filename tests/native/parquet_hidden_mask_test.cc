// SPDX-License-Identifier: MIT
// Tests for ParquetFile::hidden_mask (RowMask bitmap deletion vectors):
// alternating deletes, overlapping ranges+masks, count-only summaries without page reads,
// nested text columns, multi-file & shared masks, page-reuse isolation, errors, cancellation,
// and concurrent execution.
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "check.h"
#include "parquet_files.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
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

    // Mixed-null count(opt_v), min/max/sum, filters, uncastable hidden rows, ORDER BY LIMIT, and nested list<varchar>.
    const char* queries[]{
        "SELECT count(*), count(opt_v), min(id), max(id), sum(id), sum(opt_v) FROM alt",
        "SELECT count(*), sum(CAST(txt AS BIGINT)) FROM alt WHERE CAST(txt AS BIGINT) >= 4000",
        "SELECT id, txt FROM alt WHERE id BETWEEN 1995 AND 2010 ORDER BY id",
        "SELECT id FROM alt ORDER BY id DESC LIMIT 10",
        "SELECT count(*), sum(list_length(tags)) FROM alt WHERE tags IS NOT NULL",
        "SELECT id % 13 AS k, count(*), sum(id) FROM alt GROUP BY k ORDER BY k",
    };
    const char* ref_queries[]{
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
  int64_t expected_visible = 0, expected_sum = 0;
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
    }
  }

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

    // Nested column over overlapping ranges + masks.
    const auto nested = session.Sql("SELECT count(*), sum(list_length(tags)) FROM multi WHERE tags IS NOT NULL").Collect();
    CHECK(nested.num_rows() == 1);
  }
}

// 3. ReusePagesWith isolation: self-join of the same file with two different RowMasks must NOT share pages.
void SelfJoinDifferentMasks() {
  auto rt = MakeTestRuntime({4, 2, 128 * MiB});
  Session session(rt, 64 * MiB);
  constexpr int64_t kRows = 4096;
  auto bytes = MakeFixture(session, 0, kRows, 1024);
  auto f = MemoryFile(bytes, std::make_shared<std::vector<std::byte>>(bytes), "shared.parquet");
  auto hide_odd = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r & 1) == 1; });
  auto hide_even = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r & 1) == 0; });

  session.RegisterQuery("evens", ScanParquet(session, {{.file = f, .hidden_mask = hide_odd}}));
  session.RegisterQuery("odds", ScanParquet(session, {{.file = f, .hidden_mask = hide_even}}));
  // Disjoint sets -> inner join MUST return 0!
  CHECK(RowsOf(session.Sql("SELECT count(*) FROM evens a JOIN odds b ON a.id = b.id").Collect()) ==
        std::vector<std::string>{"0"});
  // Same mask -> inner join returns 2048!
  CHECK(RowsOf(session.Sql("SELECT count(*) FROM evens a JOIN evens b ON a.id = b.id").Collect()) ==
        std::vector<std::string>{"2048"});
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
  // Also trigger SelectPages with a join runtime filter + profiling enabled.
  ExpectError(ErrorCode::ResourceLimit, "count rl", [&] {
    (void)session.Sql("SELECT sum(a.id) FROM tc_rl a JOIN (SELECT 10 AS k) b ON a.id = b.k").Collect({.profile = true});
  });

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

  // 5b. 8 threads running mixed queries concurrently against one shared RowMask + overlapping ranges.
  auto shared_mask = std::make_shared<FnMask>(kRows, [](uint64_t r) { return (r % 3) == 1 || (r >= 3000 && r < 4000); }, true);
  std::vector<RowRange> ranges{{0, 50}, {3500, 4200}};
  int64_t want_cnt = 0, want_sum = 0;
  for (int64_t r = 0; r < kRows; ++r) {
    const uint64_t u = static_cast<uint64_t>(r);
    if ((u < 50) || (u >= 3500 && u < 4200) || (u % 3 == 1) || (u >= 3000 && u < 4000)) continue;
    ++want_cnt;
    want_sum += r;
  }
  const std::string want = std::to_string(want_cnt) + "|" + std::to_string(want_sum);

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
            CHECK(res.num_rows() == 1);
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
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"alternating deletes and summaries", AlternatingDeletesAndSummaries},
      {"overlapping ranges and multi-file", OverlappingRangesAndMultiFile},
      {"self-join different masks", SelfJoinDifferentMasks},
      {"errors and validation", ErrorsAndValidation},
      {"cancel and concurrent stress", CancelAndConcurrentStress},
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
