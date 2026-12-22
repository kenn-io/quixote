// SPDX-License-Identifier: MIT
// Session::FromSource(schema, open): a table that a host opens again for each
// execution. The host side builds its batches as Arrow C Data, as an outside
// caller has to.
#include <algorithm>
#include <atomic>
#include <cstring>
#include <functional>
#include <iostream>
#include <latch>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "table_source.h"
#include "utf8.h"

using namespace quixote;

namespace {
using Columns = std::vector<std::size_t>;

// One row of the host's table. `n` is null in the row where it has no value.
struct Event {
  int64_t id;
  std::optional<int64_t> n;
  std::string name;
  int64_t day;
};
const Schema kEvents{{{"id", Type::Int64, false, {}},
                      {"n", Type::Int64, true, {}},
                      {"name", Type::Utf8, true, {}},
                      {"day", Type::Int64, false, {}}},
                     {}};

std::vector<Event> Rows(int64_t begin, int64_t end) {
  std::vector<Event> rows;
  for (auto i = begin; i < end; ++i) rows.push_back({i, i, "e" + std::to_string(i), i % 2});
  return rows;
}

// Buffers of one exported batch, exactly as long as their contents so that a
// sanitizer sees any read past the end.
struct HostArray {
  std::shared_ptr<std::atomic<int>> live;
  std::vector<std::vector<std::byte>> buffers;
  std::vector<std::vector<const void*>> lists;
  std::vector<ArrowArray> children;
  std::vector<ArrowArray*> pointers;
  std::vector<int32_t*> offsets;
  const void* root[1]{nullptr};
  ~HostArray() { if (live) --*live; }
};
struct HostSchema {
  std::vector<ArrowSchema> children;
  std::vector<ArrowSchema*> pointers;
};

Schema Narrow(const Schema& schema, const Columns& columns) {
  Schema out{{}, schema.metadata};
  for (const auto c : columns) out.fields.push_back(schema.fields[c]);
  return out;
}

// Exports `rows` with the given columns. `damage` sees the array before the
// engine's importer does.
Batch HostBatch(const std::vector<Event>& rows, const Columns& columns,
                std::shared_ptr<std::atomic<int>> live = {},
                const std::function<void(HostArray&)>& damage = {}) {
  auto array = std::make_unique<HostArray>();
  if (live) ++*live;
  array->live = std::move(live);
  array->children.reserve(columns.size());
  auto names = std::make_unique<HostSchema>();
  names->children.reserve(columns.size());
  auto store = [&](const void* data, std::size_t bytes) -> void* {
    auto& buffer = array->buffers.emplace_back(bytes);
    if (bytes) std::memcpy(buffer.data(), data, bytes);
    return buffer.data();
  };
  const auto length = static_cast<int64_t>(rows.size());
  for (const auto c : columns) {
    const auto& field = kEvents.fields[c];
    auto& list = array->lists.emplace_back();
    if (field.type == Type::Utf8) {
      std::vector<int32_t> offsets{0};
      std::string text;
      for (const auto& row : rows) {
        text += row.name;
        offsets.push_back(static_cast<int32_t>(text.size()));
      }
      auto* stored = store(offsets.data(), offsets.size() * sizeof(int32_t));
      array->offsets.push_back(static_cast<int32_t*>(stored));
      list = {nullptr, stored, store(text.data(), text.size())};
    } else {
      std::vector<int64_t> values;
      std::vector<uint8_t> valid((rows.size() + 7) / 8);
      bool nulls = false;
      for (std::size_t r = 0; r < rows.size(); ++r) {
        const auto value = c == 0 ? rows[r].id : c == 1 ? rows[r].n : std::optional(rows[r].day);
        values.push_back(value.value_or(-1));
        if (value) valid[r / 8] |= uint8_t(1u << (r % 8));
        nulls |= !value;
      }
      const void* bits = nulls ? store(valid.data(), valid.size()) : nullptr;
      list = {bits, store(values.data(), values.size() * sizeof(int64_t))};
    }
    array->children.push_back({length, list[0] ? -1 : 0, 0, static_cast<int64_t>(list.size()), 0, list.data(), nullptr, nullptr,
                               [](ArrowArray* a) { a->release = nullptr; }, nullptr});
    names->children.push_back({field.type == Type::Utf8 ? "u" : "l", field.name.c_str(), nullptr,
                               field.nullable ? ARROW_FLAG_NULLABLE : 0, 0, nullptr, nullptr,
                               [](ArrowSchema* s) { s->release = nullptr; }, nullptr});
  }
  // The vectors above have stopped growing, so these addresses stay valid.
  for (std::size_t i = 0; i < columns.size(); ++i) {
    array->children[i].buffers = array->lists[i].data();
    array->pointers.push_back(&array->children[i]);
    names->pointers.push_back(&names->children[i]);
  }
  if (damage) damage(*array);
  const auto width = static_cast<int64_t>(columns.size());
  ArrowSchema schema{"+s", "", nullptr, 0, width, names->pointers.data(), nullptr,
                     [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
  ArrowArray out{length, 0, 0, 1, width, array->root, array->pointers.data(), nullptr,
                 [](ArrowArray* a) {
                   delete static_cast<HostArray*>(a->private_data);
                   a->release = nullptr;
                 }, array.get()};
  try {
    auto batch = ImportArray(&schema, &out);
    array.release();
    return batch;
  } catch (...) {
    // A failed import leaves both structs with the caller.
    if (out.release) array.release(), out.release(&out);
    throw;
  }
}

// What the engine did to the host.
struct Log {
  std::atomic<int> opens{0}, reads{0}, cancels{0}, sources{0};
  std::shared_ptr<std::atomic<int>> batches = std::make_shared<std::atomic<int>>(0);
  std::mutex mutex;
  std::vector<Columns> requests;
};

class EventSource : public BatchSource {
 public:
  EventSource(std::shared_ptr<Log> log, Schema schema, std::function<std::optional<Batch>(int)> read)
      : log_(std::move(log)), schema_(std::move(schema)), read_(std::move(read)) { ++log_->sources; }
  ~EventSource() override { --log_->sources; }
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    ++log_->reads;
    return read_(call_++);
  }
  void RequestCancel() noexcept override {
    ++log_->cancels;
    if (!stopped_.exchange(true)) cancelled_.count_down();
  }
  void WaitForCancel() { cancelled_.wait(); }
 private:
  std::shared_ptr<Log> log_;
  Schema schema_;
  std::function<std::optional<Batch>(int)> read_;
  int call_ = 0;
  std::atomic<bool> stopped_{false};
  std::latch cancelled_{1};
};

using Open = std::function<std::shared_ptr<BatchSource>(const ScanRequest&)>;

void Record(Log& log, const ScanRequest& request) {
  ++log.opens;
  std::lock_guard lock(log.mutex);
  log.requests.push_back(request.columns);
}

// A well-behaved host: it returns the requested columns of every row, ignores
// the filter and splits the rows over batches, one of them empty.
Open Table100(const std::shared_ptr<Log>& log) {
  return [log](const ScanRequest& request) {
    Record(*log, request);
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [log, columns = request.columns](int call) -> std::optional<Batch> {
          if (call == 0) return HostBatch(Rows(0, 37), columns, log->batches);
          if (call == 1) return HostBatch({}, columns, log->batches);
          if (call == 2) return HostBatch(Rows(37, 100), columns, log->batches);
          return {};
        });
  };
}

// Rows differ between opens: a statement that opened this twice would mix them.
Open Changing(const std::shared_ptr<Log>& log) {
  return [log](const ScanRequest& request) {
    Record(*log, request);
    const int64_t shift = 1000 * log->opens;
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [columns = request.columns, shift](int call) -> std::optional<Batch> {
          if (call == 2) return {};
          return HostBatch(Rows(shift + call * 3, shift + call * 3 + 3), columns);
        });
  };
}

void Idle(const std::shared_ptr<Runtime>& runtime, const Log& log) {
  CHECK(log.sources == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

template <class F>
std::string Fails(ErrorCode code, F run) {
  try { run(); }
  catch (const EngineError& error) {
    if (error.code() != code) throw;
    return error.what();
  }
  CHECK(!"the query succeeded");
  return {};
}

void EachExecutionOpensOneScanOfTheNeededColumns() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(kEvents, Table100(log)));

  auto sum = session.Sql("SELECT sum(n) FROM events WHERE n >= 95");
  CHECK(log->opens == 0);
  CHECK(Values(sum.Collect()) == std::vector<Cell>{485});
  CHECK(Values(sum.Collect()) == std::vector<Cell>{485});
  CHECK(log->requests == (std::vector<Columns>{{1}, {1}}));
  Idle(runtime, *log);

  // A column that only the filter reads, and one that only the sort reads.
  log->requests.clear();
  auto top = session.Sql("SELECT id FROM events WHERE day = 1 ORDER BY n DESC LIMIT 2");
  CHECK(Values(top.Collect()) == (std::vector<Cell>{99, 97}));
  CHECK(log->requests == (std::vector<Columns>{{0, 1, 3}}));

  log->requests.clear();
  auto grouped = session.Sql("SELECT day, count(name) FROM events GROUP BY day ORDER BY day").Collect();
  CHECK(Values(grouped, 0) == (std::vector<Cell>{0, 1}));
  CHECK(Values(grouped, 1) == (std::vector<Cell>{50, 50}));
  CHECK(log->requests == (std::vector<Columns>{{2, 3}}));

  // The expression API, without a name, and with every column.
  log->requests.clear();
  auto all = session.FromSource(kEvents, Table100(log)).Collect();
  CHECK(all.schema() == kEvents && all.num_rows() == 100);
  CHECK(Values(all, 3) == Values(session.FromSource(kEvents, Table100(log)).Select({Col("day")}).Collect()));
  CHECK(log->requests == (std::vector<Columns>{{0, 1, 2, 3}, {3}}));
  Idle(runtime, *log);

  // A producer that already speaks Arrow C Stream needs no source class.
  auto stream = session.FromSource(kEvents, [](const ScanRequest& request) {
    ArrowArrayStream out{};
    ExportTable(Table::FromBatches(Narrow(kEvents, request.columns), {HostBatch(Rows(0, 9), request.columns)}), &out);
    return ImportStream(&out);
  }).Filter(Col("day").Equal(Lit(int64_t{1}))).Select({Col("n").Sum()});
  CHECK(Values(stream.Collect()) == std::vector<Cell>{16});
  CHECK(Values(stream.Collect()) == std::vector<Cell>{16});
}

void CountingRowsNeedsNoColumns() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(kEvents, Table100(log)));
  CHECK(Values(session.Sql("SELECT count(*) FROM events").Collect()) == std::vector<Cell>{100});
  CHECK(Values(session.Sql("SELECT count(*) FROM (SELECT * FROM events LIMIT 5)").Collect()) ==
        std::vector<Cell>{5});
  CHECK(Values(session.Sql("SELECT count(*) FROM events a CROSS JOIN (SELECT 1 LIMIT 1) b").Collect()) ==
        std::vector<Cell>{100});
  CHECK(log->requests == (std::vector<Columns>{{}, {}, {}}));
  Idle(runtime, *log);
}

void OneExecutionReadsTheTableOnce() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(kEvents, Changing(log)));
  // Runs `sql` as a first open, whose ids are 1000 to 1005.
  auto run = [&](const std::string& sql) {
    log->opens = 0;
    log->requests.clear();
    auto result = session.Sql(sql).Collect();
    CHECK(log->opens == 1);
    Idle(runtime, *log);
    return result;
  };
  CHECK(Values(run("SELECT count(a.n + length(b.name)) FROM events a JOIN events b ON a.id = b.id")) ==
        std::vector<Cell>{6});
  CHECK(log->requests == (std::vector<Columns>{{0, 1, 2}}));

  auto both = run("SELECT id AS v FROM events WHERE day = 1 UNION ALL SELECT n FROM events WHERE id = 1000");
  CHECK(Values(both) == (std::vector<Cell>{1001, 1003, 1005, 1000}));
  CHECK(log->requests == (std::vector<Columns>{{0, 1, 3}}));

  CHECK(Values(run("SELECT count(*) FROM (SELECT id FROM events INTERSECT SELECT n FROM events)")) ==
        std::vector<Cell>{6});
  CHECK(Values(run("SELECT count(*) FROM (SELECT id AS v FROM events UNION ALL SELECT 5) u "
                   "JOIN events e ON u.v = e.n")) == std::vector<Cell>{6});
  // Decorrelation and grouping sets turn one reference into several.
  CHECK(Values(run("SELECT count(*) FROM events e WHERE n = "
                   "(SELECT max(i.n) FROM events i WHERE i.day = e.day)")) == std::vector<Cell>{2});
  auto rollup = run("SELECT day, count(*) FROM events GROUP BY ROLLUP (day) ORDER BY day");
  CHECK(Values(rollup, 1) == (std::vector<Cell>{3, 3, 6}));
}

void PlanningAndUnreachedInputsOpenNothing() {
  auto runtime = MakeTestRuntime({2, 1, 1 << 20});
  Session session(runtime, 1 << 20);
  auto log = std::make_shared<Log>();
  auto events = session.FromSource(kEvents, Table100(log));
  session.RegisterQuery("events", events);
  CHECK(session.GetTableSchema("events") == kEvents);
  CHECK(session.ListTables().size() == 1);
  auto query = session.Sql("SELECT name FROM events WHERE n > 3 ORDER BY id");
  (void)query.Explain();
  CHECK(query.schema().fields.size() == 1);
  CHECK(session.Sql("DESCRIBE events").Collect().num_rows() == 4);
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT missing FROM events"); });
  CHECK(events.Limit(0).Collect().num_rows() == 0);
  auto first = session.FromTable(Table::FromBatches(kEvents, {HostBatch(Rows(0, 3), {0, 1, 2, 3})}));
  CHECK(first.UnionAll(events).Limit(2).Collect().num_rows() == 2);
  CHECK(log->opens == 0);

  // A query the runtime does not admit leaves the table for a later attempt.
  std::optional<Table> held = first.Select({Col("id").Add(Lit(int64_t{1}))}).Collect();
  Fails(ErrorCode::ResourceLimit, [&] { (void)events.Collect(); });
  CHECK(log->opens == 0);
  held.reset();
  CHECK(events.Collect().num_rows() == 100);
  CHECK(log->opens == 1);
}

void ConcurrentExecutionsHaveTheirOwnSources() {
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  // Neither open returns until both executions have called it.
  auto together = std::make_shared<std::latch>(2);
  auto events = session.FromSource(kEvents, [log, together, open = Table100(log)](const ScanRequest& request) {
    together->arrive_and_wait();
    return open(request);
  });
  auto low = events.Filter(Col("id").Less(Lit(int64_t{40}))).Select({Col("n").Sum()}).Stream();
  auto high = events.Select({Col("day").Sum()}).Stream();
  auto a = low.Next();
  auto b = high.Next();
  CHECK(Values(Table::FromBatches(a->schema(), {*a})) == std::vector<Cell>{780});
  CHECK(Values(Table::FromBatches(b->schema(), {*b})) == std::vector<Cell>{50});
  CHECK(!low.Next() && !high.Next());
  CHECK(log->opens == 2);
  std::ranges::sort(log->requests);
  CHECK(log->requests == (std::vector<Columns>{{0, 1}, {3}}));
  Idle(runtime, *log);
}

void BrokenHostsFailTheQuery() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  auto fails = [&](ErrorCode code, Open open) {
    auto query = session.FromSource(kEvents, std::move(open)).Select({Col("id"), Col("n")});
    const auto message = Fails(code, [&] { (void)query.Collect(); });
    Idle(runtime, *log);
    return message;
  };
  // Opens a source with this schema whose batches have these columns.
  auto shaped = [&](Schema schema, Columns first, Columns second) -> Open {
    return [log, schema, first, second](const ScanRequest&) {
      return std::make_shared<EventSource>(log, schema, [first, second](int call) -> std::optional<Batch> {
        if (call == 2) return {};
        return HostBatch(Rows(0, 4), call ? second : first);
      });
    };
  };
  const Columns wanted{0, 1};
  const auto expected = Narrow(kEvents, wanted);

  Fails(ErrorCode::Invalid, [&] { (void)session.FromSource(kEvents, Open{}); });
  Fails(ErrorCode::Invalid, [&] {
    (void)session.FromSource({{kEvents.fields[0], kEvents.fields[0]}, {}}, Table100(log));
  });
  fails(ErrorCode::Invalid, [](const ScanRequest&) { return std::shared_ptr<BatchSource>(); });

  // Schemas the request did not ask for: missing, extra, swapped, renamed,
  // another type, another nullability, and metadata that was not registered.
  fails(ErrorCode::Type, shaped(Narrow(kEvents, {0}), {0}, {0}));
  fails(ErrorCode::Type, shaped(kEvents, {0, 1, 2, 3}, {0, 1, 2, 3}));
  fails(ErrorCode::Type, shaped(Narrow(kEvents, {1, 0}), {1, 0}, {1, 0}));
  for (const auto& change : std::vector<std::function<void(Schema&)>>{
           [](Schema& s) { s.fields[1].name = "m"; },
           [](Schema& s) { s.fields[1].type = Type::Float64; },
           [](Schema& s) { s.fields[1].nullable = false; },
           [](Schema& s) { s.metadata = {{"k", "v"}}; }}) {
    auto schema = expected;
    change(schema);
    fails(ErrorCode::Type, shaped(schema, wanted, wanted));
  }
  CHECK(log->reads == 0);

  // The source promises the right schema and a batch breaks the promise. That
  // ends the source where it was read, so no cancel follows.
  CHECK(fails(ErrorCode::Type, shaped(expected, {1, 0}, wanted)).find("column 0 is 'n'") != std::string::npos);
  fails(ErrorCode::Type, shaped(expected, wanted, {0}));
  fails(ErrorCode::Type, shaped(expected, wanted, {0, 3}));
  CHECK(log->cancels == 0);

  // One source object cannot serve two executions.
  auto cached = std::make_shared<EventSource>(log, expected, [wanted](int call) -> std::optional<Batch> {
    if (call) return {};
    return HostBatch(Rows(0, 4), wanted);
  });
  auto reuse = session.FromSource(kEvents, [cached](const ScanRequest&) { return cached; })
      .Select({Col("id"), Col("n")});
  CHECK(reuse.Collect().num_rows() == 4);
  Fails(ErrorCode::Invalid, [&] { (void)reuse.Collect(); });
  CHECK(cached->schema() == expected && log->sources == 1);
}

void HostExceptionsReachTheCaller() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  auto message = [&](const Open& open) -> std::string {
    try { (void)session.FromSource(kEvents, open).Collect(); }
    catch (const std::runtime_error& error) { return error.what(); }
    return "no error";
  };
  CHECK(message([](const ScanRequest&) -> std::shared_ptr<BatchSource> {
    throw std::runtime_error("no such worker");
  }) == "no such worker");
  CHECK(message([log](const ScanRequest& request) {
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [columns = request.columns](int call) -> std::optional<Batch> {
          if (call) throw std::runtime_error("worker went away");
          return HostBatch(Rows(0, 4), columns);
        });
  }) == "worker went away");
  Idle(runtime, *log);
}

void MalformedBatchesAreRejected() {
  auto runtime = MakeTestRuntime({4, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  // Reads every byte the offsets describe, so a missed check reads past the end.
  auto run = [&](std::function<Batch(const Columns&)> make) {
    auto query = session.FromSource(kEvents, [log, make](const ScanRequest& request) {
      return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
          [make, columns = request.columns](int call) -> std::optional<Batch> {
            if (call) return {};
            return make(columns);
          });
    });
    return query.Select({Col("id"), Col("name").Upper().Alias("name")}).Collect();
  };
  auto damaged = [&](std::function<void(HostArray&)> damage) {
    Fails(ErrorCode::Invalid, [&] {
      (void)run([&](const Columns& columns) { return HostBatch(Rows(0, 4), columns, {}, damage); });
    });
    Idle(runtime, *log);
  };
  damaged([](HostArray& a) { a.children[0].length = 3; });
  damaged([](HostArray& a) { a.children[1].length = 3; });
  damaged([](HostArray& a) { a.children[1].offset = -1; });
  damaged([](HostArray& a) { a.offsets[0][2] = 1 << 20; });   // descends afterwards
  damaged([](HostArray& a) { a.offsets[0][0] = -4; });
  damaged([](HostArray& a) { a.offsets[0][4] = -4; });
  damaged([](HostArray& a) { a.lists[1][1] = nullptr; });
  damaged([](HostArray& a) {  // a null in a required column
    static const uint8_t none = 0;
    a.lists[0][0] = &none;
    a.children[0].null_count = -1;
  });

  // Offsets that change between the import and the hand-over are caught too. The
  // other workers must then neither read on nor publish a total without the batch.
  for (int i = 0; i < 50; ++i) {
    log->reads = 0;
    auto stream = session.FromSource(kEvents, [log](const ScanRequest& request) {
      return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
          [columns = request.columns](int call) -> std::optional<Batch> {
            if (call) return {};
            int32_t* offsets = nullptr;
            auto batch = HostBatch(Rows(0, 4), columns, {}, [&](HostArray& a) { offsets = a.offsets[0]; });
            offsets[2] = 1 << 20;
            return batch;
          });
    }).Select({Col("name").Upper().Count()}).Stream({.max_contexts = 4});
    Fails(ErrorCode::Invalid, [&] { (void)stream.Next(); });
    CHECK(log->reads == 1);
  }
  Idle(runtime, *log);

  // Text is not checked, but a cut-off UTF-8 sequence stays inside its value.
  CHECK(run([](const Columns& columns) {
    return HostBatch({{1, 1, "ok", 0}, {2, 2, "cut \xf0\x9f", 0}}, columns);
  }).num_rows() == 2);
}

void CancelStopsABlockedRead() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20), other(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  auto entered = std::make_shared<std::latch>(1);
  auto stream = session.FromSource(kEvents, [log, entered](const ScanRequest& request) {
    auto slot = std::make_shared<EventSource*>(nullptr);
    auto source = std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [entered, slot](int) -> std::optional<Batch> {
          entered->count_down();
          (*slot)->WaitForCancel();
          throw EngineError(ErrorCode::Cancelled, "worker stopped");
        });
    *slot = source.get();
    return source;
  }).Stream();
  entered->wait();
  // The blocked read holds the only I/O worker and no CPU worker.
  auto table = Table::FromBatches(kEvents, {HostBatch(Rows(0, 3), {0, 1, 2, 3})});
  CHECK(Values(other.FromTable(table).Select({Col("id").Sum()}).Collect()) == std::vector<Cell>{3});
  session.Cancel();
  Fails(ErrorCode::Cancelled, [&] { (void)stream.Next(); });
  CHECK(log->reads == 1 && log->cancels == 1);
  Idle(runtime, *log);
}

void CancelDuringOpenIsNotLost() {
  auto log = std::make_shared<Log>();
  std::latch entered{1}, release{1};
  const auto open = std::make_shared<const Open>([&](const ScanRequest& request) {
    Record(*log, request);
    entered.count_down();
    release.wait();
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [](int) -> std::optional<Batch> { return {}; });
  });
  // The source that the pipeline reads: the cancel arrives before there is a
  // host source to pass it to, so the host source must never be read.
  {
    auto source = detail::OpenOnFirstRead(kEvents, {1}, open);
    CHECK(source->schema() == Narrow(kEvents, {1}));
    std::optional<ErrorCode> code;
    std::thread reader([&] {
      try { (void)source->Next(); }
      catch (const EngineError& error) { code = error.code(); }
    });
    entered.wait();
    source->RequestCancel();
    release.count_down();
    reader.join();
    CHECK(code == ErrorCode::Cancelled);
    CHECK(log->opens == 1 && log->reads == 0 && log->sources == 0);
  }
  // Cancelled before the first read: the host is not called at all.
  auto source = detail::OpenOnFirstRead(kEvents, {1}, open);
  source->RequestCancel();
  Fails(ErrorCode::Cancelled, [&] { (void)source->Next(); });
  CHECK(log->opens == 1);
}

void ASourceHearsOneCancelAndNoneAfterItsEnd() {
  auto log = std::make_shared<Log>();
  const auto open = std::make_shared<const Open>(Table100(log));
  auto stopped = detail::OpenOnFirstRead(kEvents, {1}, open);
  CHECK(stopped->Next());
  stopped->RequestCancel();
  stopped->RequestCancel();
  CHECK(log->cancels == 1);
  auto ended = detail::OpenOnFirstRead(kEvents, {1}, open);
  while (ended->Next()) {}
  ended->RequestCancel();
  CHECK(!ended->Next());
  CHECK(log->cancels == 1 && log->opens == 2);
}

void AFailedReadEndsTheSourceAtOnce() {
  auto log = std::make_shared<Log>();
  auto source = detail::OpenOnFirstRead(kEvents, {1}, std::make_shared<const Open>([log](const ScanRequest& request) {
    Record(*log, request);
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [](int) -> std::optional<Batch> { throw EngineError(ErrorCode::IO, "worker went away"); });
  }));
  Fails(ErrorCode::IO, [&] { (void)source->Next(); });
  CHECK(log->sources == 0);
  source->RequestCancel();
  CHECK(!source->Next());
  CHECK(log->opens == 1 && log->reads == 1 && log->cancels == 0);
}

void ACancelKeepsTheFactoryAliveUntilItReturns() {
  // The read ends and lets go of `open` while the host still handles the cancel.
  // The source may use what `open` captured until RequestCancel() returns.
  struct Race {
    std::weak_ptr<int> captured;
    std::latch reading{1}, cancelling{1}, ended{1};
    bool alive = false;
  };
  struct Racing final : BatchSource {
    Racing(Schema schema, Race& race) : schema_(std::move(schema)), race_(race) {}
    const Schema& schema() const override { return schema_; }
    std::optional<Batch> Next() override {
      race_.reading.count_down();
      race_.cancelling.wait();
      return {};
    }
    void RequestCancel() noexcept override {
      race_.cancelling.count_down();
      race_.ended.wait();
      race_.alive = !race_.captured.expired();
    }
    Schema schema_;
    Race& race_;
  };
  Race race;
  auto token = std::make_shared<int>(0);
  race.captured = token;
  auto source = detail::OpenOnFirstRead(kEvents, {1}, std::make_shared<const Open>(
      [&race, token = std::move(token)](const ScanRequest& request) {
        return std::make_shared<Racing>(Narrow(kEvents, request.columns), race);
      }));
  std::thread reader([&] {
    (void)source->Next();
    race.ended.count_down();
  });
  race.reading.wait();
  source->RequestCancel();
  reader.join();
  CHECK(race.alive);
  CHECK(race.captured.expired());
}

void LimitStopsAnEndlessSource() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(kEvents, [log](const ScanRequest& request) {
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [columns = request.columns](int call) -> std::optional<Batch> {
          return HostBatch(Rows(call * 2, call * 2 + 2), columns);
        });
  }));
  CHECK(Values(session.Sql("SELECT id FROM events LIMIT 3").Collect()) == (std::vector<Cell>{0, 1, 2}));
  CHECK(log->cancels == 1);
  Idle(runtime, *log);
  CHECK(Values(session.Sql("SELECT id FROM events UNION ALL SELECT n FROM events LIMIT 3").Collect()) ==
        (std::vector<Cell>{0, 1, 2}));
  CHECK(log->cancels == 2);
  Idle(runtime, *log);
}

void SourcesEndBeforeTheQueryDoes() {
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>(), tail = std::make_shared<Log>();
  auto entered = std::make_shared<std::latch>(1);
  // Only the cancel ends this read. Session::Cancel() can return before it arrives.
  auto second = session.FromSource(kEvents, [=](const ScanRequest& request) {
    auto slot = std::make_shared<EventSource*>(nullptr);
    auto source = std::make_shared<EventSource>(tail, Narrow(kEvents, request.columns),
        [=](int) -> std::optional<Batch> {
          entered->count_down();
          (*slot)->WaitForCancel();
          return {};
        });
    *slot = source.get();
    return source;
  });
  auto stream = session.FromSource(kEvents, Table100(log)).UnionAll(second).Select({Col("id").Sum()}).Stream();
  // The second branch starts after the first has ended. Its source is gone by
  // then, and a later cancel must not reach it.
  entered->wait();
  CHECK(log->reads == 4 && log->sources == 0);
  session.Cancel();
  Fails(ErrorCode::Cancelled, [&] { (void)stream.Next(); });
  CHECK(log->cancels == 0 && tail->cancels == 1);
  Idle(runtime, *tail);
}

void CancelDuringOpenEndsTheQuery() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  for (const bool twice : {false, true}) {
    auto log = std::make_shared<Log>();
    std::latch entered{1}, release{1};
    auto events = session.FromSource(kEvents, [&, log](const ScanRequest& request) {
      entered.count_down();
      release.wait();
      // Endless until cancelled, so a lost cancel would hang here.
      auto slot = std::make_shared<EventSource*>(nullptr);
      auto source = std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
          [slot](int) -> std::optional<Batch> {
            (*slot)->WaitForCancel();
            return {};
          });
      *slot = source.get();
      return source;
    });
    auto stream = (twice ? events.UnionAll(events) : events).Stream();
    entered.wait();
    session.Cancel();
    release.count_down();
    Fails(ErrorCode::Cancelled, [&] { (void)stream.Next(); });
    Idle(runtime, *log);
  }
}

// The same rows in memory answer every query the same way.
void ResultsMatchAnInMemoryTable() {
  const Schema schema{kEvents.fields, {{"origin", "test"}}};
  auto runtime = MakeTestRuntime({4, 2, 128 << 20});
  Session host(runtime, 32 << 20), memory(runtime, 32 << 20);
  auto rows = Rows(0, 100);
  for (std::size_t i = 0; i < rows.size(); i += 7) rows[i].n = {};
  auto log = std::make_shared<Log>();
  host.RegisterQuery("events", host.FromSource(kEvents, [=](const ScanRequest& request) {
    Record(*log, request);
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [rows, columns = request.columns](int call) -> std::optional<Batch> {
          if (call == 2) return {};
          const auto middle = rows.begin() + 41;
          return HostBatch(call ? std::vector(middle, rows.end()) : std::vector(rows.begin(), middle), columns);
        });
  }));
  memory.RegisterTable("events", Table::FromBatches(kEvents, {HostBatch(rows, {0, 1, 2, 3})}));
  const auto few = Table::FromBatches(kEvents, {HostBatch(Rows(95, 105), {0, 1, 2, 3})});
  host.RegisterTable("few", few);
  memory.RegisterTable("few", few);
  auto text = [](Session& session, const std::string& sql) {
    // One text column per row, sorted, so that every type compares alike.
    std::vector<std::string> out;
    const auto result = session.Sql(sql).Collect();
    for (const auto& batch : result.batches()) {
      const auto& values = detail::Columns(batch)[0];
      for (uint64_t r = 0; r < batch.num_rows(); ++r)
        out.emplace_back(detail::StringAt(values, r).value_or("null"));
    }
    std::ranges::sort(out);
    return out;
  };
  for (const std::string sql : {
           "SELECT concat(name, ' ', row_number() OVER (ORDER BY id DESC)) FROM events",
           "SELECT concat(day, ' ', count(n) OVER (PARTITION BY day ORDER BY id)) FROM events",
           "SELECT concat(count(*) OVER ()) FROM events",
           "SELECT concat(f.id, ' ', e.name) FROM few f LEFT JOIN events e ON f.id = e.id",
           "SELECT concat(e.id, ' ', f.name) FROM events e LEFT JOIN few f ON f.id = e.id AND f.n > e.day",
           "SELECT concat(e.id, ' ', f.id) FROM events e FULL JOIN few f ON f.id = e.id",
           "SELECT name FROM events WHERE id NOT IN (SELECT id FROM few)",
           "SELECT name FROM few f WHERE EXISTS (SELECT 1 FROM events e WHERE e.id = f.id)",
           "SELECT name FROM events EXCEPT SELECT name FROM few",
           "SELECT concat(day, ' ', count(DISTINCT n)) FROM events GROUP BY day",
           "SELECT concat(count(*)) FROM events a CROSS JOIN events b",
           "SELECT concat(count(*)) FROM (SELECT 1 FROM events UNION ALL SELECT 2 FROM events) u",
           "SELECT concat(max(a.n), ' ', min(b.name)) FROM events a JOIN events b ON a.id = b.n WHERE b.day = 1"}) {
    log->opens = 0;
    const auto expected = text(memory, sql);
    if (text(host, sql) != expected || expected.empty()) throw std::runtime_error("differs: " + sql);
    if (log->opens != 1) throw std::runtime_error("opens: " + sql);
  }
  Idle(runtime, *log);

  // Metadata of the registered schema is part of what the source must deliver.
  auto counted = host.FromSource(schema, [](const ScanRequest& request) {
    auto batch = HostBatch(Rows(0, 9), request.columns);
    ArrowSchema exported{};
    ArrowArray array{};
    ExportArray(batch, &exported, &array);
    // One entry in Arrow's layout: native-endian int32 lengths before each text.
    static const std::string metadata("\1\0\0\0\6\0\0\0origin\4\0\0\0test", 22);
    ArrowSchema named{"+s", "", metadata.data(), 0, exported.n_children, exported.children, nullptr,
                      [](ArrowSchema* s) { s->release = nullptr; }, nullptr};
    auto relabelled = ImportArray(&named, &array);
    exported.release(&exported);
    ArrowArrayStream out{};
    ExportTable(Table::FromBatches(relabelled.schema(), {relabelled}), &out);
    return ImportStream(&out);
  });
  CHECK(Values(counted.Select({CountRows()}).Collect()) == std::vector<Cell>{9});
  CHECK(counted.Select({Col("n")}).Collect().schema().metadata == schema.metadata);
}

void ReplayingMoreThanTheBudgetFails() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 256 << 10);
  auto log = std::make_shared<Log>();
  auto events = session.FromSource(kEvents, [log](const ScanRequest& request) {
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns),
        [columns = request.columns](int call) -> std::optional<Batch> {
          return HostBatch(Rows(call * 100, call * 100 + 100), columns);
        });
  });
  // One reader streams an endless table. Two need its rows kept.
  CHECK(events.Limit(5000).Select({CountRows()}).Collect().num_rows() == 1);
  Fails(ErrorCode::ResourceLimit, [&] {
    (void)events.Join(events, {"id"}, {"id"}).Select({CountRows()}).Collect();
  });
  Idle(runtime, *log);
}

void DroppingAStreamReleasesTheSourceButNotItsBatches() {
  auto log = std::make_shared<Log>();
  std::optional<Batch> kept;
  {
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 16 << 20);
    auto stream = session.FromSource(kEvents, Table100(log)).Stream();
    kept = stream.Next();
    CHECK(runtime->stats().imported_logical_bytes > 0);
    { auto dropped = std::move(stream); }
    Idle(runtime, *log);
    session.Close();
    runtime->Close();
  }
  CHECK(*log->batches == 1);
  CHECK(Values(Table::FromBatches(kept->schema(), {*kept}), 1)[36] == 36);
  kept.reset();
  CHECK(*log->batches == 0);
}

void TheFactoryLivesWithItsQueries() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  auto token = std::make_shared<int>(0);
  const std::weak_ptr<int> alive = token;
  auto open = [token = std::move(token), inner = Table100(log)](const ScanRequest& request) { return inner(request); };
  session.RegisterQuery("events", session.FromSource(kEvents, std::move(open)));
  std::optional<Query> query = session.Sql("SELECT name FROM events");
  CHECK(session.Unregister("events"));
  CHECK(query->Collect().num_rows() == 100);
  std::optional<ResultStream> stream = query->Stream();
  query.reset();
  std::size_t rows = 0;
  while (auto batch = stream->Next()) rows += batch->num_rows();
  CHECK(rows == 100);
  stream.reset();
  CHECK(alive.expired());

  auto again = std::make_shared<int>(0);
  const std::weak_ptr<int> registered = again;
  session.RegisterQuery("events", session.FromSource(kEvents,
      [again = std::move(again), inner = Table100(log)](const ScanRequest& request) { return inner(request); }));
  CHECK(!registered.expired());
  session.Close();
  CHECK(registered.expired());
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"needed columns", EachExecutionOpensOneScanOfTheNeededColumns},
      {"no columns", CountingRowsNeedsNoColumns},
      {"one open", OneExecutionReadsTheTableOnce},
      {"no open", PlanningAndUnreachedInputsOpenNothing},
      {"concurrent", ConcurrentExecutionsHaveTheirOwnSources},
      {"broken hosts", BrokenHostsFailTheQuery},
      {"exceptions", HostExceptionsReachTheCaller},
      {"malformed batches", MalformedBatchesAreRejected},
      {"cancel read", CancelStopsABlockedRead},
      {"cancel open", CancelDuringOpenIsNotLost},
      {"one cancel", ASourceHearsOneCancelAndNoneAfterItsEnd},
      {"failed read", AFailedReadEndsTheSourceAtOnce},
      {"cancel at end", ACancelKeepsTheFactoryAliveUntilItReturns},
      {"limit", LimitStopsAnEndlessSource},
      {"early end", SourcesEndBeforeTheQueryDoes},
      {"cancel while opening", CancelDuringOpenEndsTheQuery},
      {"same results", ResultsMatchAnInMemoryTable},
      {"replay budget", ReplayingMoreThanTheBudgetFails},
      {"dropped stream", DroppingAStreamReleasesTheSourceButNotItsBatches},
      {"factory lifetime", TheFactoryLivesWithItsQueries},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
