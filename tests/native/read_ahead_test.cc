// SPDX-License-Identifier: MIT
// How far the contexts of an ordered scan read ahead of the consumer. A scan without a filter gives every
// row that it reads, so what is read ahead takes memory. Scripts say who reads what, and the tests wait
// for a context to give up, so that they do not depend on the scheduler.
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "scan.h"
#include "shared_subplan.h"
#include "test_platform.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <thread>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

namespace {
constexpr uint64_t kLimit = 8 << 20;
// The rows of a page, and those that contexts may read ahead of a consumer that has not waited for any yet.
constexpr uint64_t kPage = 100, kFirstLead = 4 * kPage;
// The memory for each context that a query needs to read ahead.
constexpr uint64_t kContextMemory = 1 << 20;

struct PagedScan : ScanPlan {
  // Reads `rows` rows from `ordinal` on, whose values are their row numbers, or skips them.
  struct Page {
    uint64_t ordinal, rows;
    bool skip = false;
    // Memory that the context takes with this page, and gives back at its next one.
    uint64_t hoard = 0;
    // The context stays in this page until the condition holds.
    std::function<bool()> until{};
  };
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<std::vector<Page>> scripts;
  // A context gives way after each page, so that the consumer gets a turn.
  bool gives_way = true;
  // The pages that each context has read, and how often it has found nothing that it may do.
  mutable std::vector<std::atomic<size_t>> read;
  std::vector<std::atomic<size_t>> waits;
  explicit PagedScan(std::vector<std::vector<Page>> pages)
      : scripts(std::move(pages)), read(scripts.size()), waits(scripts.size()) {}
  const Schema& schema() const override { return fields; }

  struct State : ScanState {
    const PagedScan& plan;
    std::shared_ptr<QueryBudget> budget;
    // The page that each context reads next, and the rows of it that are already out.
    std::vector<size_t> next;
    std::vector<uint64_t> done;
    std::vector<std::optional<Batch>> output;
    std::vector<MutableBuffer> hoards;
    std::vector<char> turn_over;
    State(const PagedScan& plan, std::shared_ptr<QueryBudget> budget)
        : plan(plan), budget(std::move(budget)), next(plan.scripts.size()),
          done(plan.scripts.size()), output(plan.scripts.size()), hoards(plan.scripts.size()),
          turn_over(plan.scripts.size()) {}
    std::optional<uint64_t> NextOrdinal(size_t index) const override {
      const auto& script = plan.scripts[index];
      return next[index] < script.size() ? script[next[index]].ordinal + done[index] : no_more_rows;
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { return {}; }
    ScanResult Next(QueryState& query, size_t index, uint64_t max_rows, ScanWork&) override {
      if (std::exchange(turn_over[index], false)) return {ScanStatus::Yield, {}, 0, 0};
      const auto& script = plan.scripts[index];
      if (next[index] == script.size()) return {ScanStatus::Finished, {}, 0, 0};
      const auto& page = script[next[index]];
      while (page.until && !page.until() && !query.IsTerminal()) std::this_thread::yield();
      hoards[index] = page.hoard ? MutableBuffer::Allocate(budget, page.hoard) : MutableBuffer{};
      const auto ordinal = page.ordinal + done[index], rows = page.skip ? page.rows : std::min(page.rows - done[index], max_rows);
      done[index] += rows;
      if (done[index] == page.rows) ++next[index], ++plan.read[index], done[index] = 0, turn_over[index] = plan.gives_way;
      if (page.skip) return {ScanStatus::Skipped, {}, rows, ordinal};
      auto data = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
      for (uint64_t r = 0; r < rows; ++r) {
        const int64_t value = ordinal + r;
        std::memcpy(data.data() + r * sizeof(value), &value, sizeof(value));
      }
      Column column{std::move(data).Freeze(), {}, 0};
      output[index] = MakeBatch(budget, plan.fields, rows, {&column, 1});
      return {ScanStatus::Ready, Columns(*output[index]), rows, ordinal};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this, std::move(budget));
  }
};
using Page = PagedScan::Page;

std::vector<Page> Pages(uint64_t ordinal, size_t count, uint64_t rows = kPage) {
  std::vector<Page> pages;
  for (size_t i = 0; i < count; ++i) pages.push_back({ordinal + i * rows, rows});
  return pages;
}

std::vector<Cell> Expected(const PagedScan& source) {
  std::vector<Cell> rows;
  for (const auto& script : source.scripts)
    for (const auto& page : script)
      for (uint64_t r = 0; r < page.rows && !page.skip; ++r) rows.push_back(int64_t(page.ordinal + r));
  std::ranges::sort(rows);
  return rows;
}

// Runs the scan, or the query that `over` puts on top of it. The consumer takes each batch at once, but
// none before `takes` holds. It is another stage, which may take the rows in any order, or the caller, who may keep all rows.
enum class Consumer { Stage, AnyOrder, Caller, Keeps };
using Over = std::function<Query(Query, Session&)>;
std::vector<Cell> Run(const std::shared_ptr<PagedScan>& source, uint64_t limit = kLimit,
                      const std::function<bool()>& takes = {}, const Over& over = {},
                      Consumer consumer = Consumer::Stage) {
  const auto contexts = source->scripts.size();
  auto runtime = MakeTestRuntime({contexts, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  auto scan = QueryAccess::Make(session, std::make_shared<Input>(source));
  if (over) scan = over(std::move(scan), session);
  const auto& data = QueryAccess::Data(scan);
  auto output = std::make_shared<OutputState>();
  output->internal_sink = consumer == Consumer::Stage || consumer == Consumer::AnyOrder;
  output->ordered_output = consumer != Consumer::AnyOrder;
  output->rows_stay = consumer == Consumer::Keeps;
  auto body = MakePipeline(data.input, data.Plan(), output, false, contexts, limit).invoke;
  std::vector<Cell> received;
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, size_t index) {
    auto result = body(state, index);
    if (result == InvokeResult::Waiting || result == InvokeResult::OutputBlocked) ++source->waits[index];
    bool wake = false;
    {
      std::lock_guard lock(output->mutex);
      if (!takes || takes()) {
        while (auto batch = output->TakeBatch(&wake)) {
          for (const auto& value : Values(Table::FromBatches(source->schema(), {*batch}))) received.push_back(value);
          // A context that took a batch comes back for the next one, as in a query.
          result = InvokeResult::Ready;
        }
      }
      if (output->finished) wake = true;
    }
    if (wake) state.Wake();
    if (output->finished) return InvokeResult::Finished;
    // Nobody wakes a context for a consumer that does not take the batches.
    if (result == InvokeResult::Cancelled || (result == InvokeResult::Waiting && !takes)) return result;
    return InvokeResult::Ready;
  }, limit, [output] { output->Fail(); }, contexts);
  const bool finished = query->WaitFor(20s);
  if (!finished) query->Cancel();
  CHECK(finished);
  query->Wait();
  query.reset();
  CHECK(output->finished && !output->failed);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  if (!output->ordered_output) std::ranges::sort(received);
  return received;
}

// The second context reads its whole row group before the first one has its first page. The result keeps
// the order.
void ANearRowGroupIsReadCompletely() {
  auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 2), Pages(2 * kPage, 2)});
  source->scripts[0][0].until = [&read = source->read] { return read[1] == 2; };
  CHECK(Run(source) == Expected(*source));
}

// Holds once a context has looked for work twice more, and so has seen all that happened before. Only a run
// with `takes` lets a context look again that has found nothing.
std::function<bool()> LooksAgain(const std::shared_ptr<PagedScan>& source, size_t context) {
  return [s = source.get(), context, before = std::optional<size_t>()]() mutable {
    if (!before) before = s->waits[context];
    return s->waits[context] > *before + 1;
  };
}
const auto always = [] { return true; };

// How many pages the second context has read when it finds that it has to wait. The first one has none yet. With other steps above the
// scan, the second one can also wait for these, so it has to come three times without a further page.
size_t PagesBeforeWaiting(uint64_t ordinal, uint64_t limit, uint64_t hoard = 0, Consumer consumer = Consumer::Stage, const Over& over = {}) {
  auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 1), Pages(ordinal, 4)});
  if (ordinal > kPage) source->scripts[0].push_back({kPage, ordinal - kPage, true});
  source->scripts[1][0].hoard = hoard;
  size_t read = 0;
  source->scripts[0][0].until = [&, s = source.get(), since = size_t{0}]() mutable {
    const size_t waits = s->waits[1], before = std::exchange(read, s->read[1].load());
    if (read != before) since = waits;
    return over ? read && waits > since + 2 : waits > 0;
  };
  CHECK(Run(source, limit, over ? std::function<bool()>(always) : nullptr, over, consumer) == Expected(*source));
  return read;
}

void AContextWaitsAfterOnePage() {
  // Its rows are too far away.
  CHECK(PagesBeforeWaiting(kFirstLead + kPage, kLimit) == 1);
  // They are near, but the query has little memory for each context, or has already used most of it.
  CHECK(PagesBeforeWaiting(kPage, 2 * kContextMemory - 2) == 1);
  CHECK(PagesBeforeWaiting(kPage, 2 * kContextMemory, kContextMemory + (100 << 10)) == 1);
  CHECK(PagesBeforeWaiting(kPage, 2 * kContextMemory, kContextMemory / 2) == 3);
}

// For the caller, contexts also read ahead with less memory, but only while half of it is free.
void LittleMemoryIsEnoughForTheCaller() {
  constexpr uint64_t little = 2 * kContextMemory - 2;
  CHECK(PagesBeforeWaiting(kPage, little, 0, Consumer::Caller) == 3);
  CHECK(PagesBeforeWaiting(kPage, little, little / 2, Consumer::Caller) == 1);
  CHECK(PagesBeforeWaiting(kFirstLead + kPage, little, 0, Consumer::Caller) == 1);
}

// A join and a union hand the rows on as they come. So the scan below them reads ahead for the caller, too. But it does not below a
// sort, which needs the memory for its rows, or below a limit, which may need no more of them.
void StepsOnTheWayToTheCallerDoNotMatter() {
  constexpr uint64_t little = 2 * kContextMemory - 2;
  const Schema other{{{"y", Type::Int64, false, {}}}, {}};
  const auto few = [&](Session& session) { return session.FromTable(Table::FromBatches(other, {FixtureBatch(other, {{int64_t{1}, int64_t{7}}})})); };
  const Over join = [&](Query scan, Session& session) { return scan.Join(few(session), {"x"}, {"y"}, JoinType::Left).Select({Col("x")}); };
  const Over sorted = [&](Query scan, Session& session) { return join(std::move(scan), session).Sort({{"x"}}); };
  const Over both = [&](Query scan, Session& session) { return scan.UnionAll(few(session).Filter(Col("y").Less(Lit(int64_t{0}))).Select({Col("y").Alias("x")})); };
  const Over limited = [&](Query scan, Session& session) { return both(std::move(scan), session).Limit(1000); };
  for (const auto& over : {join, both}) {
    CHECK(PagesBeforeWaiting(kPage, little, 0, Consumer::Caller, over) == 3);
    CHECK(PagesBeforeWaiting(kPage, little, little / 2, Consumer::Caller, over) == 1);
    CHECK(PagesBeforeWaiting(kPage, little, 0, Consumer::Stage, over) == 1);
  }
  CHECK(PagesBeforeWaiting(kPage, little, 0, Consumer::Caller, sorted) == 1);
  CHECK(PagesBeforeWaiting(kPage, little, 0, Consumer::Caller, limited) == 1);
  // If nobody needs the order of a union, as below a grouping, its parts do not keep one, and nobody waits for a turn.
  CHECK(PagesBeforeWaiting(kPage, little, 0, Consumer::AnyOrder, both) == 4);
}

// A join keeps all rows of its right side, as a collected result does. So the scan of that side reads ahead too, whatever comes after
// the join. The rows leave the join in any order here, so a sort puts them right.
void TheRightSideOfAJoinReadsAhead() {
  constexpr uint64_t little = 2 * kContextMemory - 2;
  const Schema other{{{"y", Type::Int64, false, {}}}, {}};
  const Over right = [&](Query scan, Session& session) {
    const auto few = session.FromTable(Table::FromBatches(other, {FixtureBatch(other, {{int64_t{1}, int64_t{7}}})}));
    return few.Join(std::move(scan), {"y"}, {"x"}, JoinType::Right).Select({Col("x")}).Sort({{"x"}});
  };
  for (const auto consumer : {Consumer::Caller, Consumer::Stage}) {
    CHECK(PagesBeforeWaiting(kPage, little, 0, consumer, right) == 3);
    CHECK(PagesBeforeWaiting(kPage, little, little / 2, consumer, right) == 1);
    CHECK(PagesBeforeWaiting(kFirstLead + kPage, little, 0, consumer, right) == 1);
  }
}

// How many pages of 40 kB the second context has read when it finds that it has to wait, with a memory of 1 MiB. All other contexts
// stay in their first page until then, and it begins when they are there: what they are about to finish counts.
size_t LargePagesBeforeWaiting(size_t contexts, Consumer consumer) {
  auto& rows = ReadAheadSettings().first_rows;
  const uint64_t usual = rows.exchange(1'000'000), page = 5000, count = 30;
  std::vector<std::vector<Page>> scripts;
  for (size_t c = 0; c < contexts; ++c) scripts.push_back(Pages((c < 2 ? c : c + count - 1) * page, c == 1 ? count : 1, page));
  auto source = std::make_shared<PagedScan>(std::move(scripts));
  std::atomic<size_t> read = 0, begun = 0;
  source->scripts[1][0].until = [&] { return begun == contexts - 1; };
  for (size_t c = 0; c < contexts; ++c)
    if (c != 1)
      source->scripts[c][0].until = [&, s = source.get(), first = true]() mutable {
        if (std::exchange(first, false)) ++begun;
        if (!read && (s->waits[1] || s->read[1] == count)) read = s->read[1].load();
        return read > 0;
      };
  CHECK(Run(source, 1 << 20, {}, {}, consumer) == Expected(*source));
  rows = usual;
  return read;
}

// What waits for the caller takes at most a quarter of the memory. The pages that other contexts are about to finish count too,
// because nothing holds those up.
void PagesInTheMakingCount() {
  CHECK(LargePagesBeforeWaiting(2, Consumer::Caller) == 3);
  CHECK(LargePagesBeforeWaiting(5, Consumer::Caller) == 1);
}

// A caller who keeps all rows needs their memory anyway. But contexts only go on side by side while half of it is free, because each of
// them also has pages of its own until its row group ends.
void KeptRowsLeaveHalfOfTheMemoryFree() {
  const auto pages = LargePagesBeforeWaiting(2, Consumer::Keeps);
  CHECK(pages > 6 && pages < 13);
}

// The consumer takes every page and waits for the next one. So contexts may read further ahead, and the
// second one reads its row group, which would still be too far away at the fifth page.
void TheLeadGrowsForAConsumerThatWaits() {
  const uint64_t later = 4 * kPage + kFirstLead + 10;
  auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 5), Pages(later, 3)});
  auto& first = source->scripts[0];
  first.push_back({5 * kPage, later - 5 * kPage, true});
  first[1].until = [&waits = source->waits] { return waits[1] > 0; };
  first[4].until = [&read = source->read] { return read[1] == 3; };
  CHECK(Run(source) == Expected(*source));
}

// What waits for its turn may take 20 KiB for each context here, which is about 4,000 rows for both.
void TheLeadHasALimit() {
  auto& bytes = ReadAheadSettings().ahead_bytes;
  const uint64_t usual = bytes.exchange(20 << 10), later = 10 * kPage + 5000;
  auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 10), Pages(later, 4)});
  auto& first = source->scripts[0];
  first.push_back({10 * kPage, later - 10 * kPage, true});
  first[0].until = [&waits = source->waits] { return waits[1] > 0; };
  size_t read = 0;
  first[9].until = [&, s = source.get(), looked = LooksAgain(source, 1)]() mutable {
    if (!looked()) return false;
    read = s->read[1];
    return true;
  };
  CHECK(Run(source, kLimit, always) == Expected(*source));
  CHECK(read == 1);
  bytes = usual;
}

// A consumer that has not taken the first page when the others come does not wait for rows.
void TheLeadStaysForASlowConsumer() {
  const uint64_t later = kFirstLead + 200;
  auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 5), Pages(later, 4)});
  auto& first = source->scripts[0];
  first.push_back({5 * kPage, later - 5 * kPage, true});
  first[0].until = [&waits = source->waits] { return waits[1] > 0; };
  // The second context looks again after the first pages are out.
  first[4].until = LooksAgain(source, 1);
  std::optional<size_t> read;
  const auto received = Run(source, kLimit, [&, s = source.get()] {
    if (s->read[0] < 5) return false;
    if (!read) read = s->read[1];
    return true;
  });
  CHECK(received == Expected(*source));
  CHECK(read == 1);
}

// A limit takes the first rows. No context reads a page behind them, even if it has nothing else to do.
void ALimitReadsNoFurther() {
  auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 4), Pages(4 * kPage, 4)});
  source->scripts[0][0].until = [&waits = source->waits] { return waits[1] > 0; };
  auto first = Expected(*source);
  first.resize(250);
  CHECK(Run(source, kLimit, {}, [](Query scan, Session&) { return scan.Limit(250); }) == first);
  CHECK(source->read[1] == 0);
  // One that is larger than the file does not change anything.
  source = std::make_shared<PagedScan>(std::vector{Pages(0, 4), Pages(4 * kPage, 4)});
  CHECK(Run(source, kLimit, {}, [](Query scan, Session&) { return scan.Limit(5000); }) == Expected(*source));
}

// A skipped range brings later rows into the window, although no batch can go out yet.
void ASkippedRangeMovesTheWindow() {
  auto source = std::make_shared<PagedScan>(std::vector<std::vector<Page>>{
      {{0, 1'000'000, true}}, Pages(1'000'000, 1), Pages(1'000'000 + kPage, 3)});
  source->scripts[0][0].until = [&waits = source->waits] { return waits[2] > 0; };
  source->scripts[1][0].until = [&read = source->read] { return read[2] == 3; };
  CHECK(Run(source) == Expected(*source));
}

// How many rows of each part a limit above a UNION ALL takes is not known. So the lead does not grow for it,
// although its consumer waits.
void TheLeadStaysBelowALimit() {
  const uint64_t later = 10 * kPage + kFirstLead;
  for (const bool limited : {true, false}) {
    auto source = std::make_shared<PagedScan>(std::vector{Pages(0, 10), Pages(later, 4)});
    auto& first = source->scripts[0];
    first.push_back({10 * kPage, later - 10 * kPage, true});
    first[1].until = [&waits = source->waits] { return waits[1] > 0; };
    size_t read = 0;
    first[9].until = [&, limited, s = source.get(), looked = LooksAgain(source, 1)]() mutable {
      if (limited && !looked()) return false;
      read = s->read[1];
      return limited || read > 1;
    };
    auto expected = Expected(*source);
    if (limited) expected.resize(10 * kPage);
    CHECK(Run(source, kLimit, limited ? std::function<bool()>(always) : nullptr, [&](Query scan, Session&) {
      auto both = scan.UnionAll(scan.Limit(0));
      return limited ? both.Limit(10 * kPage) : both;
    }) == expected);
    CHECK(limited ? read == 1 : read > 1);
  }
}

// The pages of eight row groups that contexts read in turns, with and without a turn for the consumer.
void ManyContextsKeepTheOrder() {
  for (const bool gives_way : {true, false}) {
    std::vector<std::vector<Page>> scripts(4);
    for (uint64_t group = 0; group < 8; ++group)
      for (const auto& page : Pages(group * 20 * kPage, 20)) scripts[group % 4].push_back(page);
    const auto source = std::make_shared<PagedScan>(std::move(scripts));
    source->gives_way = gives_way;
    CHECK(Run(source) == Expected(*source));
  }
}

// A scan says where its next rows begin, before it has read them.
void ScansKnowTheirNextRow(const ScanPlan& plan) {
  auto runtime = MakeTestRuntime({1, 1, kLimit});
  Session session(runtime, kLimit);
  std::unique_ptr<ScanState> scan;
  ScanProjection projection{.outputs = {0}};
  size_t results = 0;
  bool right = true;
  std::optional<uint64_t> next;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!scan) scan = plan.Open(state.budget(), projection, 1, {});
    ScanWork work;
    next = scan->NextOrdinal(index);
    const auto result = scan->Next(state, index, 70, work);
    if (result.status == ScanStatus::Finished) {
      right &= next == ScanState::no_more_rows;
      scan.reset();
      return InvokeResult::Finished;
    }
    if (result.status == ScanStatus::Waiting) return InvokeResult::Waiting;
    if (result.status == ScanStatus::Ready) ++results, right &= next == result.ordinal;
    return InvokeResult::Ready;
  });
  query->Wait();
  CHECK(right && results > 40);  // also inside the row groups
}

void WritesOfAScanKeepTheOrder(const std::filesystem::path& dir) {
  // 40 row groups of 100 rows.
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<Cell> values;
  for (int64_t i = 0; i < 4000; ++i) values.push_back(i);
  const uint64_t limit = 512 << 20;
  auto runtime = MakeTestRuntime({4, 2, limit});
  Session session(runtime, limit);
  const auto source = (dir / "source.parquet").string(), copy = (dir / "copy.parquet").string();
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), source,
               {.row_group_rows = 100, .page_rows = 50});
  ScansKnowTheirNextRow(*QueryAccess::Data(ScanParquet(session, source)).input->scan);
  WriteParquet(ScanParquet(session, source), copy, {.row_group_rows = 700, .page_rows = 50});
  CHECK(Values(ScanParquet(session, copy).Collect()) == values);
  CHECK(Values(ScanParquet(session, source).Collect()) == values);

  // A stream that ends early gives back all memory.
  auto stream = ScanParquet(session, source).Stream();
  CHECK(stream.Next().has_value());
  stream.Close();
  CHECK(runtime->stats().working_live_bytes == 0);
}
}

int main() {
  ReadAheadSettings().first_rows = kFirstLead;
  ReadAheadSettings().query_bytes = kContextMemory;
  RUN(ANearRowGroupIsReadCompletely());
  RUN(AContextWaitsAfterOnePage());
  RUN(LittleMemoryIsEnoughForTheCaller());
  RUN(StepsOnTheWayToTheCallerDoNotMatter());
  RUN(TheRightSideOfAJoinReadsAhead());
  RUN(PagesInTheMakingCount());
  RUN(KeptRowsLeaveHalfOfTheMemoryFree());
  RUN(TheLeadGrowsForAConsumerThatWaits());
  RUN(TheLeadHasALimit());
  RUN(TheLeadStaysForASlowConsumer());
  RUN(ALimitReadsNoFurther());
  RUN(TheLeadStaysBelowALimit());
  RUN(ASkippedRangeMovesTheWindow());
  RUN(ManyContextsKeepTheOrder());
  const auto dir = MakeTestDirectory("quixote-read-ahead");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  RUN(WritesOfAScanKeepTheOrder(dir));
}
