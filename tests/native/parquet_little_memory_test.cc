// SPDX-License-Identifier: MIT
// Queries whose memory is enough for what they need, but not for all that they could take: the rows that a filter leaves and not the
// whole column, one winner and not each that there was, a constant and not one for each row.
#include <algorithm>
#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "parquet_kinds.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "scan.h"
#include "shared_subplan.h"
#include "show_row.h"

using namespace quixote;
using namespace quixote::test;

namespace {
constexpr uint64_t kKiB = 1024;

// One thread takes the memory in the same order each time.
struct OneThread {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1});
  Session session{runtime};
  std::vector<std::string> Run(const Query& query, uint64_t kib) const { return Rows(query.Collect({.memory_limit = kib * kKiB, .max_contexts = 1})); }
  void NeedsMore(const Query& query, uint64_t kib) const {
    Fails(ErrorCode::ResourceLimit, [&] { Run(query, kib); });
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
};

// With more than 18 digits a value takes 128 bits in the engine, and here ten bytes with the highest first.
PageColumn Decimals(const std::string& name, int precision, std::vector<std::optional<std::string>> values) {
  const bool wide = precision > 18;
  auto type = PageType(name, wide ? Physical::FIXED_LEN_BYTE_ARRAY : Physical::INT64, true);
  if (wide) type.__set_type_length(10);
  for (auto& value : values)
    if (wide && value) { std::ranges::reverse(*value); value->insert(0, 2, '\0'); }
  type.__set_converted_type(Converted::DECIMAL);
  type.__set_precision(precision);
  type.__set_scale(2);
  return {std::move(type), std::move(values)};
}

// The condition reads a page of 256 KiB. Both factors of all rows take 512 KiB more, 768 KiB if one is wide, and their levels and
// validity over 64 KiB. One row has both.
void ProductsOfTheRowsOfAFilter() {
  constexpr size_t kRows = 32768;
  std::vector<int64_t> ids;
  for (size_t i = 0; i < kRows; ++i) ids.push_back(static_cast<int64_t>(i));
  const auto one = [&](int64_t value) { std::vector<std::optional<std::string>> out(kRows); out[0] = Raw(value); return out; };
  auto small = Integers("d", ids);
  small.type.__set_converted_type(Converted::DECIMAL);
  small.type.__set_precision(9);
  small.type.__set_scale(0);
  const auto file = MakeFile({Integers("i", ids), small, Decimals("p", 15, one(225)), Decimals("r", 15, one(40)), Decimals("wide", 22, one(225))});
  for (const uint64_t kib : {500, 560, 620, 680, 740, 800, 860, 1000, 1400})
    for (const std::string sum : {"p * r", "p * (1 - r)", "wide * r"})
      for (const std::string condition : {"i = 0", "d = 0", "d >= 0 AND d < 1"}) {
        OneThread one_thread;
        one_thread.session.RegisterQuery("t", ScanParquet(one_thread.session, {InMemory(file)}));
        const auto got = one_thread.Run(one_thread.session.Sql("SELECT sum(" + sum + ") AS s FROM t WHERE " + condition), kib);
        CHECK(got == std::vector<std::string>{sum == "p * (1 - r)" ? "13500" : "9000"});
      }
}

// A constant is there once for each worker, and as the least of a column a second time.
void LongConstants() {
  const auto file = MakeFile({Integers("i", {1, 2, 3})});
  OneThread one;
  const std::string text(512 * kKiB, 'x');
  const auto query = ScanParquet(one.session, {InMemory(file)}).Select({Lit(text).Min().Alias("least")});
  one.NeedsMore(query, 128);
  CHECK(one.Run(query, 4096) == std::vector<std::string>{text});
}

// Each row is the new greatest and the new least one, and of the texts that were it nothing stays.
void OnlyTheLastWinnerStays() {
  OneThread one;
  one.session.Execute("CREATE TABLE t AS SELECT i, i % 2 AS k, lpad(i::VARCHAR, 4, '0') || repeat('é', 32) AS up, lpad((4095 - i)::VARCHAR, 4, '0') || repeat('é', 32) AS down FROM range(4096) AS r(i)");
  std::string end;
  for (int i = 0; i < 32; ++i) end += "é";
  CHECK(one.Run(one.session.Sql("SELECT max(up) AS most, min(down) AS least FROM t"), 192) == std::vector<std::string>{"4095" + end + "|0000" + end});
  CHECK(one.Run(one.session.Sql("SELECT k, max(up) AS most, min(down) AS least FROM t GROUP BY k ORDER BY k"), 192) ==
        (std::vector<std::string>{"0|4094" + end + "|0001" + end, "1|4095" + end + "|0000" + end}));
}

// A bound with a cast is a constant, and not a column of 32,768 numbers.
void CastsOfConstants() {
  OneThread one;
  one.session.Execute("CREATE TABLE t AS SELECT (i % 7 - 3)::INTEGER AS i FROM range(32768) AS r(i)");
  const auto bound = [](int64_t value) { return Lit(value).Cast(Type::Int32); };
  const auto rows = one.session.Sql("SELECT * FROM t");
  CHECK(one.Run(rows.Filter(Col("i").GreaterEqual(bound(-1)).And(Col("i").Less(bound(2)))).Select({CountRows().Alias("n")}), 256) == std::vector<std::string>{"14043"});
  Fails(ErrorCode::Invalid, [&] { rows.Filter(Col("i").Less(bound(int64_t{1} << 31))).Collect(); });
}

// The average of a group needs what its sum needs: a number and a count.
void AveragesInTheMemoryOfSums() {
  for (const std::string type : {"REAL", "DOUBLE"}) {
    OneThread one;
    one.session.Execute("CREATE TABLE t AS SELECT i % 8 AS k, CASE WHEN i % 5 > 0 THEN i END::" + type + " AS x FROM range(80) AS r(i)");
    one.session.Sql("SELECT k, sum(x) AS v FROM t GROUP BY k").Collect({.max_contexts = 1});
    const auto most = one.runtime->stats().peak_working_bytes;
    CHECK(one.session.Sql("SELECT k, avg(x) AS v FROM t GROUP BY k").Collect({.memory_limit = most, .max_contexts = 1}).num_rows() == 8);
  }
}

// A limit of up to 2,048 rows keeps only the best ones so far. A larger one sorts all rows, and then only its part of the order stays, as the
// output needs room, too.
void OrderOfTheRowsOfALimit() {
  OneThread one;
  one.session.Execute("CREATE TABLE t AS SELECT i AS x FROM range(32768) AS r(i)");
  CHECK(one.Run(one.session.Sql("SELECT x FROM t ORDER BY x DESC LIMIT 3"), 480) == (std::vector<std::string>{"32767", "32766", "32765"}));
  one.session.Execute("CREATE TABLE more AS SELECT i, i % 7 AS a, i % 5 AS b, i * 7919 % 6000 AS mixed, repeat('x', 40) || i AS s FROM range(6000) AS r(i)");
  for (const std::string order : {"a, b, i", "mixed"}) {
    const auto rows = one.Run(one.session.Sql("SELECT * FROM more ORDER BY " + order + " LIMIT 2100"), 256);
    CHECK(rows.size() == 2100 && rows[0].starts_with("0|0|0|0|"));
  }
}

// Wherever the memory ends while the table of the groups grows, the query gives all of it back.
void GroupsOfTextsWithTooLittleMemory() {
  OneThread one;
  one.session.Execute("CREATE TABLE t AS SELECT 'customer-' || lpad(i::VARCHAR, 6, '0') || '-long-key' AS k FROM range(4096) AS r(i)");
  const auto query = one.session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k");
  for (uint64_t kib = 32; kib < 256; kib += 8) one.NeedsMore(query, kib);
  CHECK(one.Run(query, 16384).size() == 4096);
}

// A scan that has ended holds nothing of what it has read with, also while the query goes on. A sort above it can need that memory: an as-of
// join on disk failed for it, but only if enough of the threads had read a page.
void AnEndedScanHoldsNothing() {
  constexpr size_t kContexts = 3;
  const Directory directory;
  const auto path = (directory.dir / "t.parquet").string();
  const auto runtime = MakeTestRuntime({.cpu_threads = kContexts, .io_threads = 1});
  Session session(runtime);
  WriteParquet(session.Sql("SELECT i * 7919 % 1000 AS a, 'text ' || i % 300 AS b FROM range(3000) AS r(i)"), path, {.row_group_rows = 500, .page_rows = 100});
  const auto wanted = detail::QueryAccess::Data(ScanParquet(session, path).Filter(Lit(int64_t{0}).LessEqual(Col("a"))));
  const auto& plan = *wanted.input->scan;
  const detail::ScanProjection both{.filtering = false, .outputs = {0, 1}};
  // The statistics say that all rows pass. So nobody reads the column, and all contexts share some values that stand for it.
  const detail::ScanProjection passes{.filtering = true, .filters = {0}, .outputs = {1}, .predicates = wanted.Plan()->predicates};
  // The dictionaries and the statistics say all that is wanted of the values.
  detail::ScanProjection summary{.filtering = false, .outputs = {0, 1}, .scalar_reduction = true};
  summary.summaries.emplace(2, detail::SummaryNeed{.extremes = true, .count = true});
  for (const auto* projection : std::initializer_list<const detail::ScanProjection*>{&both, &passes, &summary}) {
    std::once_flag once;
    std::unique_ptr<detail::ScanState> scan;
    std::atomic<uint64_t> opened{0}, reading{0}, ended{0}, rows{0}, summaries{0}, done{0};
    const auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState& state, size_t index) {
      const auto& memory = *state.budget()->state();
      std::call_once(once, [&] {
        const auto before = memory.Used();
        scan = plan.Open(state.budget(), *projection, kContexts, {});
        opened = memory.Used() - before;
      });
      detail::ScanWork work;
      const auto next = scan->Next(state, index, 100, work);
      if (next.status == detail::ScanStatus::Waiting) return detail::InvokeResult::Waiting;
      if (next.status != detail::ScanStatus::Finished) {
        rows += next.rows;
        summaries += next.summary != nullptr;
        reading = std::max<uint64_t>(reading, memory.Used());
        return detail::InvokeResult::Ready;
      }
      if (++done == kContexts) ended = memory.Used();
      return detail::InvokeResult::Finished;
    }, 64 << 20, {}, kContexts);
    query->Wait();
    CHECK(rows == 3000 && (projection == &summary) == (summaries > 0));
    if (projection == &both) CHECK(reading > opened + 90 * kKiB);  // The decompressor alone takes so much.
    if (ended > opened + 512) throw std::runtime_error("the scan took " + std::to_string(opened) + " bytes when it began, and has " + std::to_string(ended) + " at its end");
  }
}
}  // namespace

int main() {
  RUN(ProductsOfTheRowsOfAFilter());
  RUN(LongConstants());
  RUN(OnlyTheLastWinnerStays());
  RUN(CastsOfConstants());
  RUN(AveragesInTheMemoryOfSums());
  RUN(OrderOfTheRowsOfALimit());
  RUN(GroupsOfTextsWithTooLittleMemory());
  RUN(AnEndedScanHoldsNothing());
}
