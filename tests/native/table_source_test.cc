// SPDX-License-Identifier: MIT
// Session::FromSource(schema, open): a table that a host opens again for each
// execution. The host side builds its batches as Arrow C Data, as an outside
// caller has to.
#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <limits>
#include <map>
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
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "sql/ast.h"
#include "table_source.h"
#include "utf8.h"

using namespace quixote;

namespace {
using Columns = std::vector<std::size_t>;

// One row of the host's table. `n` and `name` are null in the rows where they have no value.
struct Event {
  int64_t id;
  std::optional<int64_t> n;
  std::optional<std::string> name;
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
  auto validity = [&](auto has_value) -> void* {
    if (std::ranges::all_of(rows, has_value)) return nullptr;
    std::vector<uint8_t> valid((rows.size() + 7) / 8);
    for (std::size_t r = 0; r < rows.size(); ++r)
      if (has_value(rows[r])) valid[r / 8] |= uint8_t(1u << (r % 8));
    return store(valid.data(), valid.size());
  };
  const auto length = static_cast<int64_t>(rows.size());
  for (const auto c : columns) {
    const auto& field = kEvents.fields[c];
    auto& list = array->lists.emplace_back();
    if (field.type == Type::Utf8) {
      std::vector<int32_t> offsets{0};
      std::string text;
      for (const auto& row : rows) {
        text += row.name.value_or("");
        offsets.push_back(static_cast<int32_t>(text.size()));
      }
      const void* bits = validity([](const Event& row) { return row.name.has_value(); });
      auto* stored = store(offsets.data(), offsets.size() * sizeof(int32_t));
      array->offsets.push_back(static_cast<int32_t*>(stored));
      list = {bits, stored, store(text.data(), text.size())};
    } else {
      std::vector<int64_t> values;
      for (const auto& row : rows) values.push_back(c == 0 ? row.id : c == 1 ? row.n.value_or(-1) : row.day);
      const void* bits = c == 1 ? validity([](const Event& row) { return row.n.has_value(); }) : nullptr;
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
  // The blocked read holds no CPU worker.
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
    auto source = detail::OpenOnFirstRead(kEvents, {{1}, {}}, open);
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
  auto source = detail::OpenOnFirstRead(kEvents, {{1}, {}}, open);
  source->RequestCancel();
  Fails(ErrorCode::Cancelled, [&] { (void)source->Next(); });
  CHECK(log->opens == 1);
}

void ASourceHearsOneCancelAndNoneAfterItsEnd() {
  auto log = std::make_shared<Log>();
  const auto open = std::make_shared<const Open>(Table100(log));
  auto stopped = detail::OpenOnFirstRead(kEvents, {{1}, {}}, open);
  CHECK(stopped->Next());
  stopped->RequestCancel();
  stopped->RequestCancel();
  CHECK(log->cancels == 1);
  auto ended = detail::OpenOnFirstRead(kEvents, {{1}, {}}, open);
  while (ended->Next()) {}
  ended->RequestCancel();
  CHECK(!ended->Next());
  CHECK(log->cancels == 1 && log->opens == 2);
}

void AFailedReadEndsTheSourceAtOnce() {
  auto log = std::make_shared<Log>();
  auto source = detail::OpenOnFirstRead(kEvents, {{1}, {}}, std::make_shared<const Open>([log](const ScanRequest& request) {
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
  auto source = detail::OpenOnFirstRead(kEvents, {{1}, {}}, std::make_shared<const Open>(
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

// A cancel marks the query and then tells its sources, and the thread that tells them can be busy.
// Here it waits until the open has ended.
void ALateCancelPreventsTheFirstRead() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  std::latch entered{1}, release{1}, telling{1}, done{1};
  auto source = detail::OpenOnFirstRead(kEvents, {{1}, {}}, std::make_shared<const Open>([&](const ScanRequest& request) {
    entered.count_down();
    release.wait();
    return Table100(log)(request);
  }));
  std::optional<ErrorCode> code;
  auto query = detail::RuntimeAccess::Start(session, [&, begun = false](detail::QueryState& state, std::size_t) mutable {
    if (!std::exchange(begun, true))
      state.StartHostCall([&] {
        try { (void)detail::ReadSource(*source, state); }
        catch (const EngineError& error) { code = error.code(); }
        done.count_down();
      });
    return detail::InvokeResult::Waiting;
  }, {}, [&] {
    telling.count_down();
    done.wait();
    source->RequestCancel();
  }, 1);
  entered.wait();
  std::thread canceller([&] { query->Cancel(); });
  telling.wait();
  release.count_down();
  canceller.join();
  Fails(ErrorCode::Cancelled, [&] { query->Wait(); });
  query.reset();
  CHECK(code == ErrorCode::Cancelled && log->opens == 1 && log->reads == 0);
  CHECK(log->sources == 0);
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

void RequestsWithoutColumnsNeedOnlyRowCounts() {
  auto schema = kEvents;
  schema.metadata = {{"origin", "test"}};
  ScanRequest some;
  some.columns = {2, 0};
  CHECK(some.Project(schema) == (Schema{{schema.fields[2], schema.fields[0]}, schema.metadata}));
  some.columns = {4};
  try { (void)some.Project(schema); CHECK(false); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Invalid); }

  try { (void)Batch::WithoutColumns(schema, 1); CHECK(false); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Invalid); }
  try { (void)Batch::WithoutColumns({}, UINT64_MAX); CHECK(false); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Invalid); }

  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(schema, [&](const ScanRequest& request) {
    CHECK(request.columns.empty());
    return std::make_shared<EventSource>(log, request.Project(schema), [&](int call) -> std::optional<Batch> {
      if (call == 3) return {};
      return Batch::WithoutColumns(Schema{{}, schema.metadata}, std::vector<uint64_t>{40, 0, 100'000}[call]);
    });
  }));
  const auto count = [&](const std::string& sql) { return Values(session.Sql(sql).Collect())[0]; };
  CHECK(count("SELECT count(*) FROM events") == Cell{100'040});
  CHECK(count("SELECT count(*) FROM (SELECT 1 FROM events OFFSET 40)") == Cell{100'000});
  CHECK(count("SELECT sum(x) FROM (SELECT 2 AS x FROM events)") == Cell{200'080});
}

// A join reads its smaller side first and keeps it in memory.
void EstimatesDecideWhichSideAJoinKeeps() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  // Both tables have 100 rows, whatever they claim.
  std::vector<Cell> ids;
  for (int64_t i = 0; i < 100; ++i) ids.push_back(i);
  const auto claim = [&](const std::string& name, std::optional<uint64_t> rows) {
    const Schema schema{{{name + "_id", Type::Int64, false, {}}}, {}};
    session.RegisterQuery(name, session.FromSource(schema, [&ids, schema](const ScanRequest& request) {
      CHECK(request.columns == Columns{0});
      return std::make_shared<EventSource>(std::make_shared<Log>(), schema, [&ids, schema](int call) -> std::optional<Batch> {
        if (call) return {};
        return FixtureBatch(schema, {ids});
      });
    }, {.estimated_rows = rows}));
  };
  constexpr uint64_t kMany = 1'000'000'000'000;
  const struct { std::optional<uint64_t> a, b; std::string kept; } cases[]{
      {10, kMany, "a"}, {kMany, 10, "b"},
      {10, {}, "a"},    {{}, 10, "b"},     // unknown is more than ten
      {kMany, {}, "b"}, {{}, kMany, "a"},  // and less than this
      {0, 10, "a"},     {10, 0, "b"},      {UINT64_MAX, 10, "b"},
  };
  for (const auto& [a, b, kept] : cases) {
    claim("a", a);
    claim("b", b);
    for (const std::string from : {"a JOIN b ON a_id = b_id", "b JOIN a ON a_id = b_id"}) {
      const auto query = session.Sql("SELECT count(*) FROM " + from);
      const auto& join = detail::QueryAccess::Data(query).input->join;
      CHECK(join && join->right.input->schema.fields.size() == 1);
      if (const auto& side = join->right.input->schema.fields[0].name; side != kept + "_id")
        throw std::runtime_error(from + ": expected " + kept + ", got " + side);
      CHECK(Values(query.Collect()) == std::vector<Cell>{100});
    }
  }
}

// "2:3..8" is a range of the third column, "2:3.." one without an upper end. "10:='x'" is a text
// that a value must equal and "10:!'x'" one that it must not. "2:null" and "2:not null" stand
// alone; beside every other condition a null cannot pass.
std::string Show(const std::vector<ScanRequest::Filter>& filters) {
  using Nulls = ScanRequest::Filter::Nulls;
  std::string out;
  for (const auto& f : filters) {
    std::string conditions;
    if (f.min || f.max)
      conditions = (f.min ? (f.min->inclusive ? "" : "(") + f.min->value.ToString() : "") + ".." +
                   (f.max ? f.max->value.ToString() + (f.max->inclusive ? "" : ")") : "");
    for (const auto& value : f.one_of) conditions += "='" + std::string(value.as_string()) + "'";
    for (const auto& value : f.none_of) conditions += "!'" + std::string(value.as_string()) + "'";
    CHECK(f.nulls != Nulls::Any && (conditions.empty() || f.nulls == Nulls::None));
    CHECK(f.one_of.empty() || f.none_of.empty());
    if (conditions.empty()) conditions = f.nulls == Nulls::Only ? "null" : "not null";
    out += (out.empty() ? "" : " ") + std::to_string(f.column) + ':' + conditions;
  }
  return out;
}

// A table whose source leaves out all rows outside the `min` and `max` that it hears, so a wrong range would
// change the result of a query.
struct RangeTable {
  const std::vector<Event> rows = [] {
    auto out = Rows(0, 100);
    for (std::size_t i = 0; i < out.size(); i += 10) out[i].n = {};
    return out;
  }();
  std::string seen;  // What the last read heard, as Show() writes it.
  int opens = 0;

  Query In(Session& session, bool allow) {
    return session.FromSource(kEvents, [this](const ScanRequest& request) {
      ++opens;
      seen = Show(request.filters);
      std::vector<Event> kept;
      for (const auto& row : rows) {
        bool skip = false;
        for (const auto& f : request.filters) {
          if (!f.min && !f.max) continue;
          const auto v = f.column == 0 ? std::optional(row.id) : f.column == 1 ? row.n : std::optional(row.day);
          skip |= !v || (f.min && *v < f.min->value.as_int64()) || (f.max && *v > f.max->value.as_int64());
        }
        if (!skip) kept.push_back(row);
      }
      return std::make_shared<EventSource>(std::make_shared<Log>(), request.Project(kEvents),
          [kept, columns = request.columns](int call) -> std::optional<Batch> {
            if (call) return {};
            return HostBatch(kept, columns);
          });
    }, {.allow_join_bounds = allow});
  }
};

// The smallest and largest key of a join reach a source that asks for them.
void JoinsTellTheSourceTheirKeys() {
  constexpr const char* kKeys = "WITH keys(k) AS (VALUES (2), (8), (5), (5)), one(k) AS (VALUES (5)), "
                                "none(k) AS (SELECT 1 WHERE false), nulls(k) AS (VALUES (CAST(NULL AS BIGINT))), "
                                "mixed(k) AS (VALUES (CAST(NULL AS BIGINT)), (7), (11)), days(d) AS (VALUES (1)), "
                                "pairs(a, b) AS (VALUES (2, 2), (8, 9), (3, 3)), e AS (SELECT id, n FROM events), "
                                "joined AS (SELECT id FROM events JOIN keys ON id = k) ";
  // What the source hears, or "-" if it is not opened at all.
  const std::pair<const char*, const char*> cases[]{
      // One source serves both readers here, and the second one needs every row.
      {"SELECT id FROM events JOIN keys ON id = k UNION ALL SELECT id FROM events", ""},
      {"SELECT id FROM events UNION ALL SELECT id FROM events JOIN keys ON id = k", ""},
      {"SELECT a.id FROM events a JOIN keys ON a.id = k JOIN events b ON a.id = b.n", ""},
      {"SELECT a.id FROM events a JOIN keys ON a.id = k WHERE a.id < (SELECT max(id) FROM events)", ""},

      {"SELECT id FROM e JOIN keys ON id = k UNION ALL SELECT id FROM e", ""},
      {"SELECT id FROM joined UNION ALL SELECT id FROM joined", ""},

      {"SELECT id FROM events JOIN keys ON id = k", "0:2..8"},
      {"SELECT id FROM e JOIN keys ON id = k", "0:2..8"},
      {"SELECT id FROM keys JOIN events ON id = k", "0:2..8"},
      {"SELECT id FROM events JOIN keys ON n = k", "1:2..8"},
      {"SELECT id FROM events JOIN one ON id = k", "0:5..5"},
      {"SELECT id FROM events JOIN mixed ON id = k", "0:7..11"},
      {"SELECT id FROM events WHERE id IN (SELECT k FROM keys)", "0:2..8"},
      {"SELECT id FROM (SELECT id, day FROM events WHERE day = 1) e JOIN keys ON id = k", "0:2..8 3:1..1"},
      {"SELECT next FROM (SELECT id, id + 1 AS next FROM events WHERE day = 1) e JOIN keys ON id = k", "0:2..8 3:1..1"},
      {"SELECT id FROM events JOIN keys ON id = k JOIN days ON day = d", "0:2..8 3:1..1"},
      {"SELECT id FROM events JOIN pairs ON id = a AND n = b", "0:2..8 1:2..9"},
      // Together with a filter of the query.
      {"SELECT id FROM events JOIN keys ON id = k WHERE id > 4", "0:5..8"},
      {"SELECT id FROM events JOIN keys ON id = k WHERE id > 4 AND name <> 'e5'", "0:5..8 2:!'e5'"},
      // No row can match.
      {"SELECT id FROM events JOIN none ON id = k", "-"},
      {"SELECT id FROM events JOIN nulls ON id = k", "-"},
      {"SELECT id FROM events JOIN keys ON id = k WHERE id > 50", "-"},
      {"SELECT id FROM events JOIN keys ON n = k WHERE n IS NULL", "-"},
      {"SELECT id FROM events WHERE id IN (SELECT k FROM none)", "-"},
      // Rows without a match count here, or an expression of a row can fail.
      {"SELECT id, k FROM events LEFT JOIN keys ON id = k", ""},
      {"SELECT id FROM events WHERE id NOT IN (SELECT k FROM keys)", ""},
      {"SELECT id, k FROM events FULL JOIN keys ON id = k", ""},
      {"SELECT id FROM (SELECT id, CAST(substr(name, 2) AS BIGINT) AS c FROM events) e JOIN keys ON id = k WHERE c >= 0", ""},
      {"SELECT small FROM (SELECT id, CAST(id AS DECIMAL(3, 0)) AS small FROM events WHERE day = 1) e JOIN keys ON id = k", "3:1..1"},
      // Here the table is the side that is looked up. A null in it makes NOT IN give no row.
      {"SELECT k FROM keys WHERE k NOT IN (SELECT n FROM events)", ""},
      {"SELECT k FROM mixed WHERE k NOT IN (SELECT n FROM events WHERE n IS NOT NULL)", "1:not null"},
      {"SELECT k FROM keys WHERE k IN (SELECT n FROM events)", "1:2..8"},
      {"SELECT k FROM mixed WHERE NOT EXISTS (SELECT 1 FROM events WHERE n = k)", "1:7..11"},
      {"SELECT k FROM mixed WHERE EXISTS (SELECT 1 FROM events WHERE n = k)", "1:7..11"},
      {"SELECT k, id FROM mixed LEFT JOIN events ON id = k", "0:7..11"},
      {"SELECT k, id FROM events RIGHT JOIN keys ON id = k", "0:2..8"},
      {"SELECT k, id FROM nulls LEFT JOIN events ON id = k", "-"},
      {"SELECT k, (SELECT max(id) FROM events WHERE n = k) FROM mixed", "1:7..11"},
      // The order below the join has to see every row.
      {"SELECT id FROM (SELECT id FROM events ORDER BY id DESC LIMIT 95) e JOIN keys ON id = k", ""},
      {"SELECT id FROM (SELECT id, count(*) AS c FROM events GROUP BY id) e JOIN keys ON id = k", ""},
      // Another expression than the column.
      {"SELECT id FROM events JOIN keys ON id + 1 = k", ""},
  };
  for (const std::size_t threads : {1, 4}) {
    RangeTable events;
    auto& [rows, seen, opens] = events;
    auto runtime = MakeTestRuntime({threads, 2, 64 << 20});
    Session host(runtime, 16 << 20), silent(runtime, 16 << 20), memory(runtime, 16 << 20);
    host.RegisterQuery("events", events.In(host, true));
    silent.RegisterQuery("events", events.In(silent, false));
    memory.RegisterTable("events", Table::FromBatches(kEvents, {HostBatch(rows, {0, 1, 2, 3})}));
    const auto run = [&](Session& session, const std::string& sql) {
      opens = 0;
      seen = "";
      const auto result = session.Sql(kKeys + sql).Collect();
      std::vector<std::vector<Cell>> out(result.num_rows());
      for (std::size_t c = 0; c < result.schema().fields.size(); ++c) {
        const auto values = Values(result, c);
        for (std::size_t r = 0; r < out.size(); ++r) out[r].push_back(values[r]);
      }
      std::ranges::sort(out);
      return out;
    };
    std::string failures;
    const auto fail = [&](const std::string& sql, const std::string& what) { failures += "\n  " + sql + "\n    " + what; };
    for (const auto& [sql, told] : cases) {
      const auto expected = run(memory, sql);
      if (run(host, sql) != expected) fail(sql, "other rows");
      if (const auto got = opens ? seen : "-"; got != told) fail(sql, "expected '" + std::string(told) + "', got '" + got + "'");
      // Without a row on the other side, the join can end before the source has to open.
      if (run(silent, sql) != expected || opens > 1 || (!opens && !expected.empty())) fail(sql, "other rows without leave");
      // Then the source hears of the query's own filter alone.
      if (seen.find(":2..") != std::string::npos || seen.find("..8") != std::string::npos || seen.find("..11") != std::string::npos)
        fail(sql, "told without leave: " + seen);
    }
    if (!failures.empty()) throw std::runtime_error(failures);
  }
}

// Each round of a recursion joins with other keys, and the source opens once for all rounds.
void ARecursionTellsNothingOfItsRounds() {
  for (const std::size_t threads : {1, 4}) {
    RangeTable events;
    auto runtime = MakeTestRuntime({threads, 2, 64 << 20});
    Session session(runtime, 16 << 20);
    session.RegisterQuery("events", events.In(session, true));
    const auto run = [&](const std::string& step) {
      events.opens = 0;
      auto ids = Values(detail::QueryAccess::Iterate(session.Sql("SELECT 2 AS id"), [&](const Query& working) {
        return session.Sql(step, {{"w", working}});
      }, false).Collect());
      std::ranges::sort(ids);
      CHECK(events.opens == 1);
      return ids;
    };
    CHECK((run("SELECT e.id + 1 FROM events e JOIN w ON e.id = w.id WHERE e.id < 6") == std::vector<Cell>{2, 3, 4, 5, 6}));
    CHECK(events.seen == "0:..5");
    CHECK((run("SELECT w.id + 1 FROM w JOIN events e ON e.id = w.id WHERE e.day < 2 AND w.id < 6") ==
           std::vector<Cell>{2, 3, 4, 5, 6}));
    // These keys are the same in each round.
    CHECK((run("SELECT w.id + 1 FROM w JOIN (SELECT e.id FROM events e JOIN (VALUES (2), (4), (3)) k(v) ON e.id = v) j "
               "ON j.id = w.id") == std::vector<Cell>{2, 3, 4, 5}));
  }
}

// The bounds of a join hold for its own rows. Another part of the query can read the same table without a join.
void JoinBoundsNeedAReaderOfTheirOwn() {
  const Schema typed{{{"i", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session(runtime, 8 << 20);
  std::string last;
  // Leaves out the rows that no reader wants.
  const auto table = session.FromSource(typed, [&](const ScanRequest& request) {
    last = Show(request.filters);
    return std::make_shared<EventSource>(std::make_shared<Log>(), typed, [request](int call) -> std::optional<Batch> {
      if (call) return {};
      std::vector<Cell> rows;
      for (int64_t i : {1, 5, 9})
        if (std::ranges::all_of(request.filters, [&](const auto& f) { return (!f.min || f.min->value == Value::Integer(Type::Int64, i)) && (!f.max || f.max->value == Value::Integer(Type::Int64, i)); }))
          rows.push_back(i);
      return FixtureBatch(Schema{{{"i", Type::Int64, false, {}}}, {}}, {rows});
    });
  }, {.estimated_rows = 1'000'000'000, .allow_join_bounds = true});
  const auto few = session.FromTable(Table::FromBatches(Schema{{{"v", Type::Int64, false, {}}}, {}}, {FixtureBatch(Schema{{{"v", Type::Int64, false, {}}}, {}}, {{5}})}));
  const auto joined = table.Join(few, {"i"}, {"v"}, JoinType::LeftSemi);
  const auto count = [&](const Query& query) { last = "not opened"; return Values(query.Select({CountRows()}).Collect())[0]; };
  CHECK(count(joined) == Cell{1} && last == "0:5..5");
  for (const auto& both : {joined.UnionAll(table), table.UnionAll(joined), joined.UnionAll(table).UnionAll(joined), joined.UnionAll(joined).UnionAll(table)}) {
    const auto rows = count(both);
    CHECK(rows == Cell{4} || rows == Cell{5});
    CHECK(last.empty());
  }
}

// The bounds have the type of the column. If the other side does not fit in memory, there are none.
void JoinBoundsOfOtherTypesAndLargeSides() {
  const Schema typed{{{"i", Type::Int32}, {"d", Type::Date32}, {"b", Type::Int64}}, {}};
  const auto directory = std::filesystem::canonical(std::filesystem::temp_directory_path()).string();
  std::vector<ScanRequest::Filter> last;
  int opens = 0;
  const auto table = [&](Session& session) {
    return session.FromSource(typed, [&](const ScanRequest& request) {
      ++opens;
      last = request.filters;
      return std::make_shared<EventSource>(std::make_shared<Log>(), request.Project(typed), [&, request](int call) -> std::optional<Batch> {
        if (call) return {};
        std::vector<std::vector<Cell>> columns;
        for (const auto c : request.columns) { (void)c; columns.push_back({1, 5, 9}); }
        return FixtureBatch(request.Project(typed), columns);
      });
    }, {.estimated_rows = 1'000'000'000, .allow_join_bounds = true});
  };
  auto runtime = MakeTestRuntime({2, 2, 64 << 20, directory});
  Session session(runtime, 4 << 20);
  session.RegisterQuery("t", table(session));
  const auto count = [&](const std::string& sql) { opens = 0; last.clear(); return Values(session.Sql(sql).Collect())[0]; };
  CHECK(count("SELECT count(*) FROM t JOIN (VALUES (CAST(5 AS INTEGER)), (CAST(7 AS INTEGER))) k(v) ON i = v") == Cell{1});
  CHECK(last.size() == 1 && last[0].column == 0 && last[0].min->value == Value::Integer(Type::Int32, 5) &&
        last[0].max->value == Value::Integer(Type::Int32, 7));
  // The keys are BIGINT here, and one of them does not fit the column.
  CHECK(count("SELECT count(*) FROM t JOIN (VALUES (5), (9000000000)) k(v) ON i = v") == Cell{1});
  CHECK(last.size() == 1 && last[0].min->value == Value::Integer(Type::Int32, 5) && !last[0].max);
  CHECK(count("SELECT count(*) FROM t JOIN (VALUES (8000000000), (9000000000)) k(v) ON i = v") == Cell{0});
  CHECK(opens == 0);
  CHECK(count("SELECT count(*) FROM t JOIN (VALUES (DATE '1970-01-02'), (DATE '1970-01-08')) k(v) ON d = v") == Cell{1});
  CHECK(last.size() == 1 && last[0].column == 1 && last[0].min->value == Value::Temporal(Type::Date32, 1) &&
        last[0].max->value == Value::Temporal(Type::Date32, 7));
  // 80,000 keys do not fit in this memory, and two do.
  Session small(runtime, 2 << 20);
  small.RegisterQuery("t", table(small));
  const auto spills = [&](const std::string& sql) {
    const auto before = runtime->stats().total_spilled_bytes;
    opens = 0;
    const auto rows = Values(small.Sql(sql).Collect())[0];
    return rows == Cell{1} && opens == 1 && runtime->stats().total_spilled_bytes > before;
  };
  CHECK(spills("SELECT count(*) FROM t JOIN (SELECT v * 5 AS v FROM range(80000) r(v)) k ON b = v"));
  // A null matches no key, whatever they are.
  CHECK(Show(last) == "2:not null");
  // Another join in the same chain still tells its own range. Its rows must come before the large one has taken
  // half of the memory, or it would spill as well.
  const Schema key{{{"v", Type::Int64, false, {}}}, {}};
  std::latch few_read{1};
  const auto keys = [&](std::function<std::optional<Batch>(int)> read, uint64_t rows) {
    return small.FromSource(key, [&key, read = std::move(read)](const ScanRequest&) {
      return std::make_shared<EventSource>(std::make_shared<Log>(), key, read);
    }, {.estimated_rows = rows});
  };
  small.RegisterQuery("few", keys([&](int call) -> std::optional<Batch> {
    if (!call) return FixtureBatch(key, {{5, 6}});
    few_read.count_down();
    return {};
  }, 2));
  small.RegisterQuery("many", keys([&](int call) -> std::optional<Batch> {
    few_read.wait();
    if (call == 20) return {};
    std::vector<Cell> values;
    for (int64_t i = 0; i < 4000; ++i) values.push_back((call * 4000 + i) * 5);
    return FixtureBatch(key, {values});
  }, 80'000));
  CHECK(spills("SELECT count(*) FROM t JOIN many ON b = many.v JOIN few ON i = few.v"));
  CHECK(Show(last) == "0:5..6 2:not null");
}

// The keys can have a larger type than the column, and reach its ends or lie beyond them.
void JoinBoundsAtTheEndsOfAType() {
  const Schema typed{{{"i8", Type::Int8}, {"i16", Type::Int16}, {"i64", Type::Int64}, {"u8", Type::UInt8},
                      {"u32", Type::UInt32}, {"u64", Type::UInt64}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  std::string seen;
  session.RegisterQuery("t", session.FromSource(typed, [&](const ScanRequest& request) {
    seen = Show(request.filters);
    return std::make_shared<EventSource>(std::make_shared<Log>(), request.Project(typed),
                                         [](int) -> std::optional<Batch> { return {}; });
  }, {.estimated_rows = 1'000'000'000, .allow_join_bounds = true}));
  struct Case { const char *column, *keys, *told; };
  for (const auto& [column, keys, told] : std::initializer_list<Case>{
           {"i8", "(-128), (127)", "0:not null"},
           {"i8", "(-129), (5)", "0:..5"},
           {"i8", "(-128), (128)", "0:not null"},
           {"i8", "(-127), (126)", "0:-127..126"},
           {"i8", "(128), (300)", "-"},
           {"i16", "(-32768), (32766)", "1:..32766"},
           {"i64", "(-9223372036854775807 - 1), (9223372036854775807)", "2:not null"},
           {"i64", "(9223372036854775807)", "2:9223372036854775807.."},
           {"i64", "(-9223372036854775807 - 1)", "2:..-9223372036854775808"},
           {"u8", "(0), (255)", "3:not null"},
           {"u8", "(255), (256)", "3:255.."},
           {"u8", "(-1), (0)", "3:..0"},
           {"u8", "(-2), (-1)", "-"},
           {"u32", "(4294967295), (5000000000)", "4:4294967295.."},
           {"u32", "(0), (4294967294)", "4:..4294967294"},
           {"u32", "(4294967296)", "-"},
           // These are not compared as INTEGER or BIGINT, so there is no range.
           {"u64", "(1), (2)", ""},
           {"i16", "(CAST(1 AS SMALLINT)), (CAST(2 AS SMALLINT))", ""},
       }) {
    seen = "-";
    (void)session.Sql(std::string("SELECT count(*) FROM t JOIN (VALUES ") + keys + ") k(v) ON " + column + " = v").Collect();
    if (seen != told)
      throw std::runtime_error(std::string(column) + " with " + keys + ": expected '" + told + "', got '" + seen + "'");
  }
}

// One of three joins cannot finish its side. The source of the others' rows then never opens.
// A statement that names a part several times opens the table below it once, and not at all if nobody asks for a row.
void RepeatedPartsOpenATableOnce() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 32 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(kEvents, Table100(log)));
  const std::string part = "WITH c0 AS (SELECT id, n FROM events)";
  std::string levels = part;
  for (int i = 1; i <= 30; ++i) {
    const auto below = "c" + std::to_string(i - 1);
    levels += ", c" + std::to_string(i) + " AS (SELECT a.id, b.n FROM " + below + " a JOIN " + below + " b USING (id))";
  }
  for (const auto& [sql, rows, opens] : {
           std::tuple{part + " SELECT a.id FROM c0 a JOIN c0 b USING (id) JOIN c0 c USING (id) LIMIT 5", 5, 1},
           std::tuple{levels + " SELECT * FROM c30 LIMIT 5", 5, 1}, std::tuple{levels + " SELECT * FROM c30", 100, 1},
           std::tuple{levels + " SELECT * FROM c30 LIMIT 0", 0, 0}}) {
    log->opens = 0;
    CHECK(session.Sql(sql).Collect().num_rows() == static_cast<uint64_t>(rows));
    CHECK(log->opens == opens);
  }
  Idle(runtime, *log);
}

// If each level reads the one below twice, a part can be held for all readers. Not one that they only pass on, because
// a LIMIT then needs a few rows of a table that may have no end.
void ALimitOverRepeatedUnionsStopsAnEndlessTable() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 16 << 20);
  auto log = std::make_shared<Log>();
  session.RegisterQuery("events", session.FromSource(kEvents, [log](const ScanRequest& request) {
    Record(*log, request);
    return std::make_shared<EventSource>(log, Narrow(kEvents, request.columns), [log, columns = request.columns](int) {
      return std::optional(HostBatch(Rows(0, 3), columns, log->batches));
    });
  }));
  for (const int levels : {4, 9}) {
    std::string sql = "WITH c0 AS (SELECT id, n FROM events WHERE n >= 0)";
    for (int i = 1; i <= levels; ++i) {
      const auto below = "SELECT * FROM c" + std::to_string(i - 1);
      sql += ", c" + std::to_string(i) + " AS (" + below + " UNION ALL " + below + ")";
    }
    CHECK(session.Sql(sql + " SELECT * FROM c" + std::to_string(levels) + " LIMIT 1").Collect().num_rows() == 1);
    Idle(runtime, *log);
  }
}

void AChainOfJoinsThatEndsEarlyOpensNothing() {
  const Schema key{{{"k", Type::Int64, false, {}}}, {}};
  for (const bool cancel : {false, true}) {
    for (int broken = 0; broken < 3; ++broken) {
      auto runtime = MakeTestRuntime({4, 3, 64 << 20});
      Session session(runtime, 16 << 20);
      RangeTable events;
      auto log = std::make_shared<Log>();
      session.RegisterQuery("events", events.In(session, true));
      for (int i = 0; i < 3; ++i) {
        session.RegisterQuery("k" + std::to_string(i), session.FromSource(key, [&, i](const ScanRequest&) {
          return std::make_shared<EventSource>(log, key, [&, i](int call) -> std::optional<Batch> {
            if (!call) return FixtureBatch(key, {{2, 8}});
            if (i != broken) return {};
            if (!cancel) throw std::runtime_error("no keys");
            session.Cancel();
            return {};
          });
        }, {.estimated_rows = 2}));
      }
      bool ended = false;
      try {
        (void)session.Sql("SELECT id FROM events JOIN k0 ON id = k0.k JOIN k1 ON n = k1.k JOIN k2 ON id = k2.k").Collect();
      } catch (const EngineError& error) {
        ended = cancel && error.code() == ErrorCode::Cancelled;
      } catch (const std::runtime_error& error) {
        ended = !cancel && error.what() == std::string("no keys");
      }
      CHECK(ended);
      CHECK(events.opens == 0);
      Idle(runtime, *log);
    }
  }
}

// The source has not opened yet while the other side of the join is still read.
void ACancelReachesASourceThatWaitsForAJoin() {
  auto runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session(runtime, 16 << 20);
  std::atomic<int> opens{0};
  session.RegisterQuery("events", session.FromSource(kEvents, [&](const ScanRequest&) -> std::shared_ptr<BatchSource> {
    ++opens;
    return nullptr;
  }, {.allow_join_bounds = true}));
  auto log = std::make_shared<Log>();
  std::latch reading{1};
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  session.RegisterQuery("keys", session.FromSource(schema, [&](const ScanRequest&) {
    auto slot = std::make_shared<EventSource*>(nullptr);
    auto source = std::make_shared<EventSource>(log, schema, [&, slot](int) -> std::optional<Batch> {
      reading.count_down();
      (*slot)->WaitForCancel();
      return {};
    });
    *slot = source.get();
    return source;
  }, {.estimated_rows = 1}));
  auto stream = session.Sql("SELECT id FROM events JOIN keys ON id = k").Stream();
  reading.wait();
  session.Cancel();
  Fails(ErrorCode::Cancelled, [&] { (void)stream.Next(); });
  Idle(runtime, *log);
  CHECK(opens == 0);
}

// Which filters turn into hints. The table is empty; only the request counts.
void FiltersBecomeHints() {
  const Schema typed{{{"i8", Type::Int8}, {"i32", Type::Int32}, {"i64", Type::Int64}, {"u8", Type::UInt8},
                      {"u64", Type::UInt64}, {"d32", Type::Date32}, {"d64", Type::Date64()}, {"f", Type::Float64},
                      {"dec", Type::Decimal128(10, 2)}, {"ts", Type::TimestampUs()}, {"s", Type::Utf8},
                      {"b", Type::Boolean}, {"ls", Type::LargeUtf8()}, {"bin", Type::Binary()}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  std::string seen;
  int opens = 0;
  session.RegisterQuery("t", session.FromSource(typed, [&](const ScanRequest& request) {
    ++opens;
    seen = Show(request.filters);
    for (const auto& f : request.filters) {
      CHECK(std::ranges::count(request.columns, f.column) == 1);
      std::vector<Value> values = f.one_of;
      values.insert(values.end(), f.none_of.begin(), f.none_of.end());
      for (const auto& end : {f.min, f.max}) {
        if (!end) continue;
        if (!typed.fields[f.column].type.is_floating()) CHECK(end->inclusive);
        values.push_back(end->value);
      }
      for (const auto& value : values) CHECK(value.type() == typed.fields[f.column].type && !value.is_null());
    }
    return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(typed, request.columns),
                                         [](int) -> std::optional<Batch> { return {}; });
  }));
  auto expect = [&](const std::string& sql, const std::string& hints) {
    opens = 0;
    (void)session.Sql(sql).Collect();
    if (opens != 1 || seen != hints)
      throw std::runtime_error(sql + ": expected '" + hints + "', got '" + seen + "'");
  };
  const std::pair<const char*, const char*> filters[]{
      {"i64 >= 95", "2:95.."},
      {"i64 > 94", "2:95.."},
      {"95 <= i64", "2:95.."},
      {"i64 < 10", "2:..9"},
      {"i64 <= -10", "2:..-10"},
      {"i64 = 7", "2:7..7"},
      {"i64 BETWEEN -5 AND 8", "2:-5..8"},
      {"i64 >= 3 AND i8 = 1 AND i64 < 8", "0:1..1 2:3..7"},
      {"i64 < 8 AND i64 >= 3 AND i64 < 20 AND i64 > 0", "2:3..7"},
      {"i32 > 5", "1:6.."},
      {"i64 BETWEEN 8 AND 3", ""},
      {"i64 BETWEEN SYMMETRIC 8 AND 3", "2:3..8"},
      {"i64 >= 10 AND i64 <> 10", "2:10.."},
      {"u8 >= 250", "3:250.."},
      {"CAST(i8 AS BIGINT) > 5", "0:6.."},
      {"d32 >= DATE '1970-02-01'", "5:1970-02-01.."},
      {"d32 < DATE '1969-12-31'", "5:..1969-12-30"},
      // Every value of the type passes, or none does. A host that narrows a bound
      // to the column's type must not be handed one that does not fit.
      {"i8 <= 1000", ""},
      {"i8 >= 1000", ""},
      {"i8 >= -128", ""},
      {"i8 >= -127 AND i8 <= 126", "0:-127..126"},
      {"i8 <= 127", ""},
      {"u8 >= 0 AND u8 <= 255", ""},
      {"i64 >= -9223372036854775807", "2:-9223372036854775807.."},
      {"u8 >= -4", ""},
      {"i64 > 9223372036854775807", ""},
      {"i64 > 5 AND i64 < 3", ""},
      // A host may read a hinted column as Int64. A UInt64 value need not fit.
      {"u64 >= 5", ""},
      {"u64 IS NULL", "4:null"},
      {"NOT (u64 IS NULL) AND u64 > 5", "4:not null"},
      {"NOT (i64 IS NOT NULL)", "2:null"},
      // Texts, compared byte by byte.
      {"s = 'x'", "10:='x'"},
      {"'x' = s", "10:='x'"},
      {"s = ''", "10:=''"},
      {"s <> 'x'", "10:!'x'"},
      {"NOT (s = 'x')", "10:!'x'"},
      {"NOT (s <> 'x')", "10:='x'"},
      {"s <> 'x' AND s <> 'y' AND s <> 'x'", "10:!'x'!'y'"},
      {"s = 'x' AND s <> 'y'", "10:='x'"},
      {"s <> 'x' AND s = 'x'", "10:='x'"},
      {"s = 'Ärger'", "10:='Ärger'"},
      {"ls = 'x'", "12:='x'"},
      {"i64 > 5 AND s = 'x' AND i8 = 1", "0:1..1 2:6.. 10:='x'"},
      // No row passes. Each value alone is still a condition that all rows would meet.
      {"s = 'x' AND s = 'y'", "10:='x'"},
      // Nulls, in a column of any type.
      {"i64 IS NULL", "2:null"},
      {"i64 IS NOT NULL", "2:not null"},
      {"NOT (i64 IS NULL)", "2:not null"},
      {"s IS NULL AND f IS NOT NULL", "7:not null 10:null"},
      {"dec IS NULL AND bin IS NULL AND b IS NOT NULL", "8:null 11:not null 13:null"},
      {"i64 IS NOT NULL AND i64 > 5", "2:6.."},
      {"s IS NOT NULL AND s <> 'x'", "10:!'x'"},
      // Again no row passes, and the range is one of the conditions.
      {"i64 IS NULL AND i64 > 5", "2:6.."},
      {"s IS NULL AND s IS NOT NULL", "10:not null"},
      // Not a condition on the values of one column that a hint can say.
      {"i64 <> 5", ""},
      {"i64 IS NULL OR i64 > 5", ""},
      {"s = 'x' OR s = 'y'", ""},
      {"s = 'x' OR i64 > 5", ""},
      {"s IS NULL OR s = 'x'", ""},
      {"s IS DISTINCT FROM 'x'", ""},
      {"s > 'x'", ""},
      {"s LIKE 'x%'", ""},
      {"NOT (s LIKE 'x%')", ""},
      {"starts_with(s, 'x')", ""},
      {"upper(s) = 'X'", ""},
      {"s = ls", ""},
      {"i64 + 1 IS NULL", ""},
      {"(i64 > 5) IS NULL", ""},
      {"(s = 'x') IS NOT NULL", ""},
      {"i64 IS NOT DISTINCT FROM 5", ""},
      {"i64 > 5 OR i8 > 5", ""},
      {"i64 + 1 > 5", ""},
      {"CAST(i64 AS INTEGER) > 5", ""},
      // No number of the query may be rounded on its way into a hint.
      {"i32 > 5.5", ""},
      {"i32 = 5.5", ""},
      {"i32 < CAST(7.5 AS DOUBLE)", ""},
      {"i64 > 5.5", ""},
      {"i64 >= 9007199254740993.5", ""},
      {"i64 = 9007199254740993.0", ""},
      {"i64 > CAST(9007199254740993 AS DOUBLE)", ""},
      {"i64 = 9007199254740993", "2:9007199254740993..9007199254740993"},
      {"i64 BETWEEN 1.5 AND 9007199254740993.5", ""},
      {"i8 < 300", ""},
      {"i8 > -129.5", ""},
      {"u8 > -0.5", ""},
      {"d32 > TIMESTAMP '2024-01-01 12:00:00'", ""},
      {"d64 >= TIMESTAMP '2024-01-01 12:00:00'", ""},
      {"i64 NOT BETWEEN 3 AND 8", ""},
      {"i64 > i32", ""},
      {"f > 1", "7:(1.0.."},
      {"dec > 1", ""},
      {"ts > TIMESTAMP '2020-01-01 00:00:00'", "9:2020-01-01 00:00:00.000001.."},
      {"b", ""},
      // The first filter can fail for a row that the second would exclude.
      {"i64 > 5 AND CAST(s AS INTEGER) = 3", "2:6.."},
      {"CAST(s AS INTEGER) = 3 AND i64 > 5", ""},
      {"s = '3' AND CAST(s AS INTEGER) = 3", "10:='3'"},
      {"CAST(s AS INTEGER) = 3 AND s = '3'", ""},
      {"CAST(s AS INTEGER) = 3 AND s IS NOT NULL", ""},
  };
  for (const auto& [filter, hints] : filters)
    expect(std::string("SELECT count(*) FROM t WHERE ") + filter, hints);

  expect("SELECT count(*) FROM (SELECT i64 AS x FROM t) WHERE x > 5", "2:6..");
  expect("SELECT i64 FROM t WHERE i64 > 5 ORDER BY i8 LIMIT 3", "2:6..");
  // These count or number rows that the outer filter drops.
  expect("SELECT count(*) FROM (SELECT * FROM t LIMIT 5) WHERE i64 > 5", "");
  expect("SELECT count(*) FROM (SELECT * FROM t OFFSET 2) WHERE i64 > 5", "");
  expect("SELECT sum(r) FROM (SELECT i64, row_number() OVER (ORDER BY i8) AS r FROM t) WHERE i64 > 5", "");
  expect("SELECT i8 FROM t WHERE i64 > 5 GROUP BY i8 HAVING max(i32) < 3", "2:6..");
  // The filter on the outer join sees rows without a match. The one in ON does not.
  expect("SELECT count(*) FROM (SELECT 1 AS k) f LEFT JOIN t ON f.k = t.i64 WHERE t.i32 IS NULL OR t.i32 > 5", "");
  expect("SELECT count(*) FROM (SELECT 1 AS k) f LEFT JOIN t ON f.k = t.i64 AND t.i8 > 3", "0:4..");
  // A union gives each reader its own filter. A join shares the table unfiltered.
  expect("SELECT i64 FROM t WHERE i64 > 5 UNION ALL SELECT i64 FROM t WHERE i64 < 3", "");
  expect("SELECT i64 FROM t WHERE i64 > 5 UNION ALL SELECT i64 FROM t WHERE i64 > 5", "");
  expect("SELECT count(*) FROM t a JOIN t b ON a.i64 = b.i64 WHERE a.i64 > 5", "");
  expect("SELECT count(*) FROM t a JOIN t b ON a.i64 = b.i64 WHERE a.s = 'x'", "");
  // A test for NULL above an outer join looks for rows without a match.
  expect("SELECT count(*) FROM (SELECT 1 AS k) f LEFT JOIN t ON f.k = t.i64 WHERE t.i64 IS NULL", "");
  expect("SELECT count(*) FROM (SELECT 1 AS k) f LEFT JOIN t ON f.k = t.i64 WHERE t.s IS NULL", "");

  // Filters that SQL splits or cannot write.
  std::vector<ScanRequest::Filter> last;
  auto table = session.FromSource(typed, [&](const ScanRequest& request) {
    ++opens;
    last = request.filters;
    seen = Show(request.filters);
    return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(typed, request.columns),
                                         [](int) -> std::optional<Batch> { return {}; });
  });
  auto requested = [&](const Query& query) {
    opens = 0;
    (void)query.Collect();
    CHECK(opens == 1);
    return seen;
  };
  auto hints = [&](const Expr& filter) { return requested(table.Filter(filter).Select({CountRows()})); };
  const auto over_five = Col("i64").Greater(Lit(int64_t{5}));
  CHECK(hints(over_five.And(Col("i8").Equal(Lit(int64_t{3})))) == "0:3..3 2:6..");
  // An And that can fail evaluates both sides for every row.
  CHECK(hints(over_five.And(Col("s").Cast(Type::Int64).Equal(Lit(int64_t{3})))).empty());
  // Both readers use the same filter, so they drop the same rows.
  const auto filtered = table.Filter(over_five);
  CHECK(requested(filtered.UnionAll(filtered)) == "2:6..");
  // Milliseconds: the last one before the date, and the first one after its midnight.
  const auto day = std::chrono::sys_days{std::chrono::year{1970} / 1 / 3};
  CHECK(hints(Col("d64").Less(Lit(day))) == "6:..1970-01-02" && last[0].max->value.as_int64() == 172'799'999);
  CHECK(hints(Col("d64").Greater(Lit(day))) == "6:1970-01-03.." && last[0].min->value.as_int64() == 172'800'001);
  // A text arrives whole.
  const std::string with_zero("a\0b", 3);
  sql::BoundParam value{Type::Utf8, false};
  value.text_val = with_zero;
  (void)requested(sql::PlanStatement(session, sql::ParseStatement("SELECT count(*) FROM w WHERE s = ?"), {{"w", table}}, {value}));
  CHECK(last.size() == 1 && last[0].one_of.size() == 1 && last[0].one_of[0].as_string() == with_zero);
  (void)hints(Col("s").NotEqual(LitUtf8(with_zero)));
  CHECK(last.size() == 1 && last[0].none_of.size() == 1 && last[0].none_of[0].as_string() == with_zero);
}

// Floating-point range hints for Float32 and Float64, including strict bounds, signed zero,
// infinities, NaN ordering, non-exact Float32 literals, and differential chunk pruning.
void FloatFilterHints() {
  const Schema typed{{{"f32", Type::Float32, true, {}},
                      {"f64", Type::Float64, true, {}},
                      {"s", Type::Utf8, true, {}}},
                     {}};
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  std::vector<ScanRequest::Filter> last;
  std::string seen;
  int opens = 0;
  auto empty_source = session.FromSource(typed, [&](const ScanRequest& request) {
    ++opens;
    last = request.filters;
    seen = Show(request.filters);
    for (const auto& f : request.filters) {
      CHECK(std::ranges::count(request.columns, f.column) == 1);
      for (const auto& end : {f.min, f.max}) {
        if (!end) continue;
        CHECK(end->value.type() == typed.fields[f.column].type && !end->value.is_null());
        if (typed.fields[f.column].type.is_floating()) {
          const double d = end->value.as_double();
          CHECK(!std::isnan(d));
          CHECK(!(d == 0.0 && std::signbit(d)));  // -0.0 is canonicalized to +0.0.
        }
      }
      if (f.min && f.max && typed.fields[f.column].type.is_floating()) {
        const double lo = f.min->value.as_double(), hi = f.max->value.as_double();
        CHECK(lo < hi || (lo == hi && f.min->inclusive && f.max->inclusive));
      }
    }
    return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(typed, request.columns),
                                         [](int) -> std::optional<Batch> { return {}; });
  });
  session.RegisterQuery("ft", empty_source);

  auto expect = [&](const std::string& where, const std::string& want) {
    opens = 0;
    last.clear();
    seen.clear();
    (void)session.Sql("SELECT count(*) FROM ft WHERE " + where).Collect();
    if (opens != 1 || seen != want)
      throw std::runtime_error(where + ": expected '" + want + "', got '" + seen + "'");
  };

  // Float64 intervals, inclusive/exclusive endpoints, reversed operands, BETWEEN, and parameters.
  expect("f64 >= 20.0 AND f64 < 40.0", "1:20.0..40.0)");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive && last[0].min->value.as_double() == 20.0 &&
        last[0].max && !last[0].max->inclusive && last[0].max->value.as_double() == 40.0);
  expect("f64 > 20.0 AND f64 <= 40.0", "1:(20.0..40.0");
  expect("f64 = 20.0", "1:20.0..20.0");
  expect("20.0 < f64 AND 40.0 >= f64", "1:(20.0..40.0");
  expect("f64 >= 20 AND f64 < 40", "1:20.0..40.0)");
  expect("f64 BETWEEN 20.0 AND 40.0", "1:20.0..40.0");
  expect("f64 BETWEEN SYMMETRIC 40.0 AND 20.0", "1:20.0..40.0");
  expect("f64 BETWEEN 40.0 AND 20.0", "");
  // Strict beats inclusive at the same endpoint in either order.
  expect("f64 >= 20.0 AND f64 > 20.0", "1:(20.0..");
  expect("f64 > 20.0 AND f64 >= 20.0", "1:(20.0..");
  expect("f64 <= 40.0 AND f64 < 40.0", "1:..40.0)");
  expect("f64 < 40.0 AND f64 <= 40.0", "1:..40.0)");
  expect("f64 >= 20.0 AND f64 < 20.0", "");

  // Bound Float64 parameters.
  opens = 0;
  last.clear();
  seen.clear();
  (void)session.Sql("SELECT count(*) FROM ft WHERE f64 >= $1 AND f64 < $2",
                    {Value::Float64(20.0), Value::Float64(40.0)})
      .Collect();
  CHECK(opens == 1 && seen == "1:20.0..40.0)");

  // Signed zero: -0.0 equals 0.0 and bounds normalize -0.0 to +0.0.
  expect("f64 = '-0.0'::DOUBLE", "1:0.0..0.0");
  expect("f64 > '-0.0'::DOUBLE", "1:(0.0..");
  expect("f64 < '-0.0'::DOUBLE", "1:..0.0)");
  expect("f64 >= '-0.0'::DOUBLE AND f64 <= 0.0", "1:0.0..0.0");
  expect("f64 > '-0.0'::DOUBLE AND f64 < 0.0", "");

  // Infinities and NaN ordering (-inf < finite < +inf < NaN); Bound::value is never NaN.
  expect("f64 >= '-inf'::DOUBLE", "");
  expect("f64 > '-inf'::DOUBLE", "1:(-inf..");
  expect("f64 < '-inf'::DOUBLE", "");
  expect("f64 <= '-inf'::DOUBLE", "1:..-inf");
  expect("f64 = '-inf'::DOUBLE", "1:..-inf");
  expect("f64 <= 'inf'::DOUBLE", "1:..inf");
  expect("f64 < 'inf'::DOUBLE", "1:..inf)");
  expect("f64 = 'inf'::DOUBLE", "1:inf..inf");
  expect("f64 > 'inf'::DOUBLE", "1:(inf..");
  expect("f64 <= 'NaN'::DOUBLE", "");
  expect("f64 < 'NaN'::DOUBLE", "1:..inf");
  expect("f64 >= 'NaN'::DOUBLE", "1:(inf..");
  expect("f64 = 'NaN'::DOUBLE", "1:(inf..");
  expect("f64 > 'NaN'::DOUBLE", "");
  expect("f64 > 'inf'::DOUBLE AND f64 < 'NaN'::DOUBLE", "");
  expect("f64 BETWEEN 20.0 AND 'NaN'::DOUBLE", "1:20.0..");
  expect("f64 BETWEEN 'NaN'::DOUBLE AND 20.0", "");
  expect("f64 BETWEEN SYMMETRIC 'NaN'::DOUBLE AND 20.0", "1:20.0..");

  // Float32 direct and widened-to-Float64 comparisons, including non-exact literals, subnormals, and >FLT_MAX.
  expect("f32 >= 20.0 AND f32 < 40.0", "0:20.0..40.0)");
  CHECK(last.size() == 1 && last[0].min && last[0].min->value.type() == Type::Float32 &&
        last[0].min->value.as_double() == 20.0 && last[0].max && !last[0].max->inclusive &&
        last[0].max->value.as_double() == 40.0);
  expect("f32 >= 20 AND f32 < 40", "0:20.0..40.0)");
  expect("f32 >= 20.0::FLOAT AND f32 < 40.0::FLOAT", "0:20.0..40.0)");
  expect("f32 = 'NaN'::DOUBLE", "0:(inf..");

  const float f01 = static_cast<float>(0.1);
  const float f01_lo = std::nextafter(f01, -std::numeric_limits<float>::infinity());
  const float f02 = static_cast<float>(0.2);
  const float f02_lo = std::nextafter(f02, -std::numeric_limits<float>::infinity());
  CHECK(static_cast<double>(f01) > 0.1 && static_cast<double>(f01_lo) < 0.1);
  CHECK(static_cast<double>(f02) > 0.2 && static_cast<double>(f02_lo) < 0.2);

  auto query_last = [&](const std::string& where) {
    opens = 0;
    last.clear();
    seen.clear();
    (void)session.Sql("SELECT count(*) FROM ft WHERE " + where).Collect();
    CHECK(opens == 1);
  };
  query_last("f32 >= 0.1");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive && last[0].min->value.as_double() == f01 && !last[0].max);
  query_last("f32 <= 0.1");
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->inclusive && last[0].max->value.as_double() == f01_lo);
  query_last("f32 < 0.1");
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->inclusive && last[0].max->value.as_double() == f01_lo);
  expect("f32 = 0.1", "");  // No Float32 equals double 0.1.
  query_last("f32 BETWEEN 0.1 AND 0.2");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive && last[0].min->value.as_double() == f01 &&
        last[0].max && last[0].max->inclusive && last[0].max->value.as_double() == f02_lo);
  // Double literals outside [-FLT_MAX, FLT_MAX] and inside (-FLT_TRUE_MIN, +FLT_TRUE_MIN).
  query_last("f32 >= 1e40");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive && std::isinf(last[0].min->value.as_double()) &&
        last[0].min->value.as_double() > 0 && !last[0].max);
  query_last("f32 <= 1e40");
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->inclusive &&
        last[0].max->value.as_double() == std::numeric_limits<float>::max());
  query_last("f32 >= -1e40");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive &&
        last[0].min->value.as_double() == std::numeric_limits<float>::lowest() && !last[0].max);
  query_last("f32 <= -1e40");
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->inclusive &&
        std::isinf(last[0].max->value.as_double()) && last[0].max->value.as_double() < 0);
  query_last("f32 >= 1e-50");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive &&
        last[0].min->value.as_double() == std::numeric_limits<float>::denorm_min() && !last[0].max);
  query_last("f32 <= 1e-50");
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->inclusive && last[0].max->value.as_double() == 0.0);
  query_last("f32 >= -1e-50");
  CHECK(last.size() == 1 && last[0].min && last[0].min->inclusive && last[0].min->value.as_double() == 0.0 && !last[0].max);
  query_last("f32 <= -1e-50");
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->inclusive &&
        last[0].max->value.as_double() == -std::numeric_limits<float>::denorm_min());

  // Adjacent float open intervals are empty and emit no min/max hint.
  expect("f32 > 16777216 AND f32 < 16777218", "");
  expect("f32 > '-inf'::FLOAT AND f32 < -3.4028234663852886e38", "");
  // Unsupported / unsafe cases omit min/max hints.
  expect("CAST(f64 AS FLOAT) >= 20.0::FLOAT", "");
  expect("f64 <> 20.0", "");
  expect("f64 < 20.0 OR f64 > 40.0", "");
  expect("f64 >= 40.0 AND f64 < 20.0", "");
  expect("CAST(s AS INTEGER) = 3 AND f64 >= 20.0", "");
  expect("f64 >= 20.0 AND CAST(s AS INTEGER) = 3", "1:20.0..");

  // Differential chunk pruning across Float64 and Float32 chunks with endpoints, -0.0, +0.0, ±inf, NaN, and NULL.
  auto make_float_batch = [](const Schema& schema, const std::vector<std::optional<double>>& f64s,
                             const std::vector<std::optional<float>>& f32s,
                             const std::vector<int64_t>& vals, const Columns& cols) {
    using namespace quixote::detail;
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
    const std::size_t rows = vals.size();
    std::vector<Column> views;
    for (const auto c : cols) {
      auto valid = std::make_shared<std::vector<std::byte>>((rows + 7) / 8);
      if (c == 0) {
        auto data = std::make_shared<std::vector<std::byte>>(rows * 8);
        for (std::size_t r = 0; r < rows; ++r) {
          if (f64s[r]) {
            (*valid)[r / 8] |= std::byte(1 << (r % 8));
            const double v = *f64s[r];
            std::memcpy(data->data() + 8 * r, &v, 8);
          }
        }
        views.push_back({Buffer::Import(ledger, data, *data), Buffer::Import(ledger, valid, *valid), 0});
      } else if (c == 1) {
        auto data = std::make_shared<std::vector<std::byte>>(rows * 4);
        for (std::size_t r = 0; r < rows; ++r) {
          if (f32s[r]) {
            (*valid)[r / 8] |= std::byte(1 << (r % 8));
            const float v = *f32s[r];
            std::memcpy(data->data() + 4 * r, &v, 4);
          }
        }
        views.push_back({Buffer::Import(ledger, data, *data), Buffer::Import(ledger, valid, *valid), 0});
      } else {
        auto data = std::make_shared<std::vector<std::byte>>(rows * 8);
        for (std::size_t r = 0; r < rows; ++r) {
          (*valid)[r / 8] |= std::byte(1 << (r % 8));
          std::memcpy(data->data() + 8 * r, &vals[r], 8);
        }
        views.push_back({Buffer::Import(ledger, data, *data), Buffer::Import(ledger, valid, *valid), 0});
      }
    }
    return MakeBatch(budget, Narrow(schema, cols), rows, views);
  };

  constexpr double kInf = std::numeric_limits<double>::infinity();
  constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
  constexpr float kInfF = std::numeric_limits<float>::infinity();
  constexpr float kNanF = std::numeric_limits<float>::quiet_NaN();
  struct FloatChunk {
    std::vector<std::optional<double>> lat;
    std::vector<std::optional<float>> lat32;
    std::vector<int64_t> temp;
    // Chunk summaries in Quixote's total order: [lo, hi] over non-NaN non-null values, plus has_nan / has_null.
    double lo64, hi64;
    bool has_num64, has_nan64, has_null64;
    float lo32, hi32;
    bool has_num32, has_nan32, has_null32;
  };
  const std::vector<FloatChunk> chunks{
      // Chunk 0: -inf, -0.0, +0.0, 10.0, NULL | Float32: -inf, f01_lo, NULL
      {{-kInf, -0.0, +0.0, 10.0, std::nullopt},
       {-kInfF, f01_lo, 0.0f, -0.0f, std::nullopt},
       {1, 2, 4, 8, 16},
       -kInf, 10.0, true, false, true,
       -kInfF, f01_lo, true, false, true},
      // Chunk 1: 20.0, 30.0 (no NaN, no NULL) | Float32: f01, f02_lo
      {{20.0, 30.0},
       {f01, f02_lo},
       {32, 64},
       20.0, 30.0, true, false, false,
       f01, f02_lo, true, false, false},
      // Chunk 2: 40.0, +inf, NaN, NULL | Float32: f02, +inf, NaN, NULL
      {{40.0, kInf, kNan, std::nullopt},
       {f02, kInfF, kNanF, std::nullopt},
       {128, 256, 512, 1024},
       40.0, kInf, true, true, true,
       f02, kInfF, true, true, true},
      // Chunk 3: NaN-only chunk (lat = NaN, lat32 = NaN; no finite/inf numbers, no NULL)
      {{kNan},
       {kNanF},
       {2048},
       0.0, 0.0, false, true, false,
       0.0f, 0.0f, false, true, false},
  };
  const Schema zarr_schema{{{"lat", Type::Float64, true, {}},
                            {"lat32", Type::Float32, true, {}},
                            {"temp", Type::Int64, false, {}}},
                           {}};
  int chunks_read = 0;
  auto can_match = [](const ScanRequest::Filter& f, double lo, double hi, bool has_num, bool has_nan, bool has_null) {
    using Nulls = ScanRequest::Filter::Nulls;
    if (f.nulls == Nulls::Only) return has_null;
    const bool num_ok = has_num &&
        (!f.min || hi > f.min->value.as_double() || (hi == f.min->value.as_double() && f.min->inclusive)) &&
        (!f.max || lo < f.max->value.as_double() || (lo == f.max->value.as_double() && f.max->inclusive));
    // Under Quixote's float order, NaN > every non-NaN bound (including +inf), so NaN passes min and fails any max.
    const bool nan_ok = has_nan && !f.max;
    return num_ok || nan_ok;
  };
  auto make_zarr = [&](bool prune) {
    return session.FromSource(zarr_schema, [&, prune](const ScanRequest& request) {
      std::vector<Batch> out;
      for (const auto& ch : chunks) {
        if (prune) {
          bool keep = true;
          for (const auto& f : request.filters) {
            if (f.column == 0) keep &= can_match(f, ch.lo64, ch.hi64, ch.has_num64, ch.has_nan64, ch.has_null64);
            if (f.column == 1) keep &= can_match(f, ch.lo32, ch.hi32, ch.has_num32, ch.has_nan32, ch.has_null32);
          }
          if (!keep) continue;
        }
        ++chunks_read;
        out.push_back(make_float_batch(zarr_schema, ch.lat, ch.lat32, ch.temp, request.columns));
      }
      return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(zarr_schema, request.columns),
          [batches = std::move(out)](int call) -> std::optional<Batch> {
            if (static_cast<std::size_t>(call) >= batches.size()) return {};
            return batches[static_cast<std::size_t>(call)];
          });
    });
  };
  session.RegisterQuery("zf_pruned", make_zarr(true));
  session.RegisterQuery("zf_full", make_zarr(false));

  struct Case {
    const char* where;
    int want_chunks;
    int64_t want_count;
    Cell want_sum;
  };
  const Case queries[]{
      // Issue #1639 half-open interval: hits only chunk 1 (20.0 -> 32, 30.0 -> 64; excludes 40.0 and NaN).
      {"WHERE lat >= 20.0 AND lat < 40.0", 1, 2, int64_t{96}},
      // Lower bound alone MUST keep NaN rows (chunks 1, 2, 3: 30->64, 40->128, +inf->256, NaN->512, NaN->2048).
      {"WHERE lat > 20.0", 3, 5, int64_t{3008}},
      // Upper bound excludes NaN (only chunk 0: -inf->1, -0->2, +0->4, 10->8).
      {"WHERE lat < 20.0", 1, 4, int64_t{15}},
      // Signed zero equality matches both -0.0 and +0.0 in chunk 0 (2 + 4).
      {"WHERE lat = 0.0", 1, 2, int64_t{6}},
      {"WHERE lat = '-0.0'::DOUBLE", 1, 2, int64_t{6}},
      // Strict > -0.0 excludes both zeros and keeps 10, 20, 30, 40, +inf, NaN, NaN across all 4 chunks.
      {"WHERE lat > '-0.0'::DOUBLE", 4, 7, int64_t{3048}},
      // = NaN prunes chunks 0 and 1 (no NaN), keeping chunks 2 and 3 (512 + 2048).
      {"WHERE lat = 'NaN'::DOUBLE", 2, 2, int64_t{2560}},
      // < NaN prunes chunk 3 (NaN-only), keeping chunks 0, 1, 2 (1+2+4+8+32+64+128+256 = 495).
      {"WHERE lat < 'NaN'::DOUBLE", 3, 8, int64_t{495}},
      // IS NULL prunes chunks 1 and 3 (no NULLs), keeping chunks 0 and 2 (16 + 1024).
      {"WHERE lat IS NULL", 2, 2, int64_t{1040}},
      // Float32 non-exact interval [0.1, 0.2): hits only chunk 1 (f01->32, f02_lo->64; excludes f01_lo and f02).
      {"WHERE lat32 >= 0.1 AND lat32 < 0.2", 1, 2, int64_t{96}},
      // Strict non-exact lower bound rounds up to inclusive f02_lo (must keep f02_lo->64, plus f02, +inf, NaN, NaN).
      {"WHERE lat32 > 0.19999998", 3, 5, int64_t{3008}},
      // Float32 = 0.1 matches nothing (all chunks scanned since contradictory hint is omitted).
      {"WHERE lat32 = 0.1", 4, 0, std::nullopt},
  };
  for (const auto& q : queries) {
    chunks_read = 0;
    const auto pruned = session.Sql(std::string("SELECT count(*), sum(temp) FROM zf_pruned ") + q.where).Collect();
    const int got_chunks = chunks_read;
    const auto full = session.Sql(std::string("SELECT count(*), sum(temp) FROM zf_full ") + q.where).Collect();
    CHECK(got_chunks == q.want_chunks);
    CHECK(Values(pruned, 0) == (std::vector<Cell>{q.want_count}));
    CHECK(Values(pruned, 1) == (std::vector<Cell>{q.want_sum}));
    CHECK(Values(pruned, 0) == Values(full, 0));
    CHECK(Values(pruned, 1) == Values(full, 1));
  }
}

// Unzoned timestamp columns receive exact typed bounds in their own unit; zoned columns and casts do not.
void TimestampFilterHints() {
  const Schema schema{
      {{"ts_s", Type::Timestamp(TimeUnit::Second), true, {}},
       {"ts_ms", Type::Timestamp(TimeUnit::Milli), true, {}},
       {"ts_us", Type::TimestampUs(), true, {}},
       {"ts_ns", Type::Timestamp(TimeUnit::Nano), true, {}},
       {"ts_utc", Type::TimestampUtc(), true, {}},
       {"ts_ny", Type::Timestamp(TimeUnit::Micro, "America/New_York"), true, {}},
       {"s", Type::Utf8, true, {}},
       {"v", Type::Int64, false, {}}},
      {}};
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  std::vector<ScanRequest::Filter> last;
  std::string seen;
  int opens = 0;
  auto empty_source = session.FromSource(schema, [&](const ScanRequest& request) {
    ++opens;
    last = request.filters;
    seen = Show(request.filters);
    for (const auto& f : request.filters) {
      for (const auto& end : {f.min, f.max}) {
        if (!end) continue;
        CHECK(end->inclusive);
        CHECK(end->value.type() == schema.fields[f.column].type && !end->value.is_null());
      }
    }
    return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(schema, request.columns),
                                         [](int) -> std::optional<Batch> { return {}; });
  });
  session.RegisterQuery("ts_t", empty_source);

  auto expect = [&](const std::string& where, const std::string& want) {
    opens = 0;
    last.clear();
    seen.clear();
    (void)session.Sql("SELECT count(*) FROM ts_t WHERE " + where).Collect();
    if (opens != 1 || seen != want)
      throw std::runtime_error(where + ": expected '" + want + "', got '" + seen + "'");
  };

  // All four unzoned units, half-open intervals, exact equality, BETWEEN, reversed, subsecond, pre-1970, and DATE.
  expect("ts_us >= TIMESTAMP '2025-01-01 04:00:00' AND ts_us < TIMESTAMP '2025-01-01 05:00:00'",
         "2:2025-01-01 04:00:00..2025-01-01 04:59:59.999999");
  CHECK(last.size() == 1 && last[0].min->value.as_int64() == 1'735'704'000'000'000LL &&
        last[0].max->value.as_int64() == 1'735'707'599'999'999LL);

  expect("ts_us = TIMESTAMP '2025-01-01 04:00:00.123456'",
         "2:2025-01-01 04:00:00.123456..2025-01-01 04:00:00.123456");
  expect("ts_us >= TIMESTAMP '2025-01-01 04:00:00.123456' AND ts_us < TIMESTAMP '2025-01-01 04:00:00.123457'",
         "2:2025-01-01 04:00:00.123456..2025-01-01 04:00:00.123456");
  expect("TIMESTAMP '2025-01-01 04:00:00' <= ts_us AND TIMESTAMP '2025-01-01 05:00:00' > ts_us",
         "2:2025-01-01 04:00:00..2025-01-01 04:59:59.999999");
  expect("ts_us BETWEEN TIMESTAMP '2025-01-01 04:00:00' AND TIMESTAMP '2025-01-01 05:00:00'",
         "2:2025-01-01 04:00:00..2025-01-01 05:00:00");
  expect("ts_us BETWEEN SYMMETRIC TIMESTAMP '2025-01-01 05:00:00' AND TIMESTAMP '2025-01-01 04:00:00'",
         "2:2025-01-01 04:00:00..2025-01-01 05:00:00");
  // Pre-1970 negative ticks and crossing epoch.
  expect("ts_us < TIMESTAMP '1970-01-01 00:00:00'", "2:..1969-12-31 23:59:59.999999");
  CHECK(last.size() == 1 && !last[0].min && last[0].max->value.as_int64() == -1);
  expect("ts_us >= TIMESTAMP '1969-12-31 23:59:59.500' AND ts_us < TIMESTAMP '1970-01-01 00:00:00.500'",
         "2:1969-12-31 23:59:59.5..1970-01-01 00:00:00.499999");
  CHECK(last.size() == 1 && last[0].min->value.as_int64() == -500'000 && last[0].max->value.as_int64() == 499'999);

  // Coarser and finer units: quoted strings & DATE coerce to the column unit without a cast on the column.
  expect("ts_s >= '2025-01-01 04:00:00' AND ts_s < '2025-01-01 05:00:00'",
         "0:2025-01-01 04:00:00..2025-01-01 04:59:59");
  CHECK(last.size() == 1 && last[0].min->value.type() == Type::Timestamp(TimeUnit::Second) &&
        last[0].min->value.as_int64() == 1'735'704'000LL && last[0].max->value.as_int64() == 1'735'707'599LL);
  expect("ts_ms >= '2025-01-01 04:00:00.250' AND ts_ms < '2025-01-01 04:00:00.750'",
         "1:2025-01-01 04:00:00.25..2025-01-01 04:00:00.749");
  CHECK(last.size() == 1 && last[0].min->value.type() == Type::Timestamp(TimeUnit::Milli) &&
        last[0].min->value.as_int64() == 1'735'704'000'250LL && last[0].max->value.as_int64() == 1'735'704'000'749LL);
  expect("ts_ns >= TIMESTAMP '2025-01-01 04:00:00' AND ts_ns < '2025-01-01 04:00:00.000000005'",
         "3:2025-01-01 04:00:00..2025-01-01 04:00:00.000000004");
  CHECK(last.size() == 1 && last[0].min->value.type() == Type::Timestamp(TimeUnit::Nano) &&
        last[0].max->value.as_int64() - last[0].min->value.as_int64() == 4);
  expect("ts_s >= DATE '2025-01-01' AND ts_s < DATE '2025-01-02'",
         "0:2025-01-01 00:00:00..2025-01-01 23:59:59");

  // Mixed precision and offset literals: SQL rewrites safe tick comparisons into exact column-unit bounds.
  expect("ts_s >= TIMESTAMP '2025-01-01 04:00:00'", "0:2025-01-01 04:00:00..");
  expect("ts_s >= TIMESTAMP '2025-01-01 04:00:00.500'", "0:2025-01-01 04:00:01..");
  expect("ts_s < TIMESTAMP '2025-01-01 04:00:00.500'", "0:..2025-01-01 04:00:00");
  expect("ts_s >= TIMESTAMP '1969-12-31 23:59:59.500'", "0:1970-01-01 00:00:00..");
  expect("ts_s < TIMESTAMP '1969-12-31 23:59:59.500'", "0:..1969-12-31 23:59:59");
  expect("ts_us >= TIMESTAMPTZ '2025-01-01 06:00:00+02:00'", "2:2025-01-01 04:00:00..");

  // Bound timestamp parameters produce the same hints as literals.
  opens = 0;
  last.clear();
  seen.clear();
  (void)session.Sql("SELECT count(*) FROM ts_t WHERE ts_us >= $1 AND ts_us < $2",
                    {Value::Temporal(Type::TimestampUs(), 1'735'704'000'000'000LL),
                     Value::Temporal(Type::TimestampUs(), 1'735'707'600'000'000LL)})
      .Collect();
  CHECK(opens == 1 && seen == "2:2025-01-01 04:00:00..2025-01-01 04:59:59.999999");

  // Unsafe / unsupported cases must omit min/max hints.
  expect("ts_utc >= TIMESTAMPTZ '2025-01-01 04:00:00Z'", "");
  expect("ts_ny >= TIMESTAMPTZ '2025-01-01 04:00:00Z'", "");
  expect("ts_utc IS NOT NULL", "4:not null");
  expect("ts_us AT TIME ZONE 'America/New_York' >= TIMESTAMPTZ '2025-01-01 04:00:00Z'", "");
  // An explicit widening cast can overflow int64 ticks, so it must emit no bound.
  expect("CAST(ts_s AS TIMESTAMP) >= TIMESTAMP '2025-01-01 04:00:00'", "");
  // Out-of-range nanosecond bounds emit no bound (either impossible or tautological).
  expect("ts_ns >= TIMESTAMP '3000-01-01 00:00:00'", "");
  expect("ts_ns < TIMESTAMP '1600-01-01 00:00:00'", "");
  expect("ts_ns >= TIMESTAMP '1600-01-01 00:00:00'", "");
  expect("ts_us <> TIMESTAMP '2025-01-01 04:00:00'", "");
  expect("ts_us < TIMESTAMP '2025-01-01 04:00:00' OR ts_us > TIMESTAMP '2025-01-01 05:00:00'", "");
  expect("ts_us >= TIMESTAMP '2025-01-01 05:00:00' AND ts_us < TIMESTAMP '2025-01-01 04:00:00'", "");
  expect("CAST(s AS INTEGER) = 3 AND ts_us >= TIMESTAMP '2025-01-01 04:00:00'", "");
  expect("ts_us >= TIMESTAMP '2025-01-01 04:00:00' AND CAST(s AS INTEGER) = 3", "2:2025-01-01 04:00:00..");

  // Extreme int64 tick boundaries via C++ Expr API.
  auto cpp_hints = [&](const Expr& filter) {
    opens = 0;
    last.clear();
    seen.clear();
    (void)empty_source.Filter(filter).Select({CountRows()}).Collect();
    CHECK(opens == 1);
    return seen;
  };
  const auto min_ts = LitTicks(INT64_MIN, Type::TimestampUs());
  const auto max_ts = LitTicks(INT64_MAX, Type::TimestampUs());
  CHECK(cpp_hints(Col("ts_us").GreaterEqual(min_ts)).empty());
  CHECK(cpp_hints(Col("ts_us").Less(min_ts)).empty());
  CHECK(cpp_hints(Col("ts_us").Greater(max_ts)).empty());
  CHECK(cpp_hints(Col("ts_us").LessEqual(max_ts)).empty());
  (void)cpp_hints(Col("ts_us").Greater(min_ts));
  CHECK(last.size() == 1 && last[0].min && last[0].min->value.as_int64() == INT64_MIN + 1 && !last[0].max);
  (void)cpp_hints(Col("ts_us").Less(max_ts));
  CHECK(last.size() == 1 && !last[0].min && last[0].max && last[0].max->value.as_int64() == INT64_MAX - 1);

  // Differential pruning test across three chunks (pre-1970, 2025 00:00..02:00, 2025 03:00..05:00 + subsecond + NULLs).
  struct Chunk {
    std::vector<Cell> ts;
    std::vector<Cell> temp;
    int64_t lo, hi;  // non-null min/max of `ts`
    bool has_null;
  };
  constexpr int64_t kHourUs = 3'600'000'000LL;
  constexpr int64_t k2025Us = 1'735'689'600'000'000LL;  // 2025-01-01 00:00:00 UTC
  const std::vector<Chunk> chunks{
      // Chunk 0: pre-1970 around epoch (-2h, -0.5s, 0, +0.5s) and a NULL.
      {{-2 * kHourUs, -500'000, 0, 500'000, std::nullopt}, {10, 20, 30, 40, 50}, -2 * kHourUs, 500'000, true},
      // Chunk 1: 2025-01-01 00:00, 01:00, 02:00 (no NULLs).
      {{k2025Us, k2025Us + kHourUs, k2025Us + 2 * kHourUs}, {60, 70, 80}, k2025Us, k2025Us + 2 * kHourUs, false},
      // Chunk 2: 2025-01-01 03:00, 04:00, 04:30:00.123456, 05:00, and a NULL.
      {{k2025Us + 3 * kHourUs, k2025Us + 4 * kHourUs, k2025Us + 4 * kHourUs + 1'800'123'456LL,
        k2025Us + 5 * kHourUs, std::nullopt},
       {90, 100, 110, 120, 130}, k2025Us + 3 * kHourUs, k2025Us + 5 * kHourUs, true},
  };
  const Schema zarr_schema{{{"time", Type::TimestampUs(), true, {}}, {"temp", Type::Int64, false, {}}}, {}};
  int chunks_read = 0, rows_sent = 0;
  auto make_zarr = [&](bool prune) {
    return session.FromSource(zarr_schema, [&, prune](const ScanRequest& request) {
      std::vector<Batch> out;
      for (const auto& chunk : chunks) {
        if (prune) {
          bool skip = false;
          for (const auto& f : request.filters) {
            if (f.column != 0) continue;
            if (f.nulls == ScanRequest::Filter::Nulls::Only && !chunk.has_null) skip = true;
            if (f.min && chunk.hi < f.min->value.as_int64()) skip = true;
            if (f.max && chunk.lo > f.max->value.as_int64()) skip = true;
          }
          if (skip) continue;
        }
        ++chunks_read;
        rows_sent += static_cast<int>(chunk.ts.size());
        std::vector<std::vector<Cell>> cols;
        for (const auto c : request.columns) cols.push_back(c == 0 ? chunk.ts : chunk.temp);
        out.push_back(FixtureBatch(Narrow(zarr_schema, request.columns), cols));
      }
      return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(zarr_schema, request.columns),
          [batches = std::move(out)](int call) -> std::optional<Batch> {
            if (static_cast<std::size_t>(call) >= batches.size()) return {};
            return batches[static_cast<std::size_t>(call)];
          });
    });
  };
  session.RegisterQuery("z_pruned", make_zarr(true));
  session.RegisterQuery("z_full", make_zarr(false));

  struct Case {
    const char* where;
    int want_chunks;
    int64_t want_count;
    Cell want_sum;
  };
  const Case queries[]{
      // Half-open interval hitting only chunk 2 (04:00 -> 100, 04:30.123456 -> 110; excludes 05:00 -> 120).
      {"WHERE time >= TIMESTAMP '2025-01-01 04:00:00' AND time < TIMESTAMP '2025-01-01 05:00:00'", 1, 2, int64_t{210}},
      // Offset TIMESTAMPTZ literal compared with unzoned column (06:00+02 == 04:00 UTC).
      {"WHERE time >= TIMESTAMPTZ '2025-01-01 06:00:00+02:00' AND time < TIMESTAMPTZ '2025-01-01 07:00:00+02:00'", 1, 2, int64_t{210}},
      // Subsecond boundary inside chunk 2.
      {"WHERE time >= TIMESTAMP '2025-01-01 04:30:00.123456' AND time < TIMESTAMP '2025-01-01 04:30:00.123457'", 1, 1, int64_t{110}},
      // Exact endpoint matching only chunk 1.
      {"WHERE time = TIMESTAMP '2025-01-01 02:00:00'", 1, 1, int64_t{80}},
      // Pre-1970 and epoch boundary hitting only chunk 0 (-0.5s -> 20, 0 -> 30; excludes +0.5s -> 40).
      {"WHERE time >= TIMESTAMP '1969-12-31 23:59:59.500' AND time < TIMESTAMP '1970-01-01 00:00:00.500'", 1, 2, int64_t{50}},
      {"WHERE time < TIMESTAMP '1970-01-01 00:00:00'", 1, 2, int64_t{30}},
      // Disjoint future interval prunes all 3 chunks.
      {"WHERE time >= TIMESTAMP '2030-01-01 00:00:00'", 0, 0, std::nullopt},
      // IS NULL prunes chunk 1 (which has no NULLs) and matches the 2 NULL rows (50 + 130).
      {"WHERE time IS NULL", 2, 2, int64_t{180}},
      // Interval with OR falls back cleanly to all chunks (NULLs 50, 130 + 04:00 100 + 04:30 110 + 05:00 120).
      {"WHERE time IS NULL OR time >= TIMESTAMP '2025-01-01 04:00:00'", 3, 5, int64_t{510}},
  };
  for (const auto& q : queries) {
    chunks_read = rows_sent = 0;
    const auto pruned = session.Sql(std::string("SELECT count(*), sum(temp), min(temp), max(temp) FROM z_pruned ") + q.where).Collect();
    const int pruned_chunks = chunks_read;
    const auto full = session.Sql(std::string("SELECT count(*), sum(temp), min(temp), max(temp) FROM z_full ") + q.where).Collect();
    CHECK(pruned_chunks == q.want_chunks);
    CHECK(Values(pruned, 0) == (std::vector<Cell>{q.want_count}));
    CHECK(Values(pruned, 1) == (std::vector<Cell>{q.want_sum}));
    for (std::size_t c = 0; c < 4; ++c) CHECK(Values(pruned, c) == Values(full, c));
  }
}

// A source may use all of a hint, part of it or nothing. The answer stays.
void SkippingRowsKeepsTheAnswer() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  auto rows = Rows(0, 100);
  for (std::size_t i = 0; i < rows.size(); i += 5) rows[i].n = {};
  for (std::size_t i = 0; i < 95; ++i) rows[i].name = "word";
  for (std::size_t i = 95; i < 100; ++i) rows[i].name = "7";
  for (std::size_t i = 1; i < 95; i += 10) rows[i].name = {};
  for (std::size_t i = 2; i < 95; i += 10) rows[i].name = "";
  Session memory(runtime, 8 << 20);
  memory.RegisterTable("events", Table::FromBatches(kEvents, {HostBatch(rows, {0, 1, 2, 3})}));

  enum class Use { Nothing, Min, Max, OneOf, NoneOf, Nulls, Everything };
  constexpr Use kUses[]{Use::Nothing, Use::Min, Use::Max, Use::OneOf, Use::NoneOf, Use::Nulls, Use::Everything};
  int64_t delivered = 0;
  auto host = [&](Use use) {
    return [&, use](const ScanRequest& request) {
      const auto value = [](const Event& e, std::size_t column) -> std::optional<Value> {
        if (column == 2) return e.name ? std::optional(Value::Utf8(*e.name)) : std::nullopt;
        const auto number = column == 0 ? std::optional(e.id) : column == 1 ? e.n : std::optional(e.day);
        return number ? std::optional(Value::Int64(*number)) : std::nullopt;
      };
      const auto uses = [use](Use member) { return use == member || use == Use::Everything; };
      std::vector<Event> kept;
      for (const auto& row : rows) {
        bool skip = false;
        for (const auto& f : request.filters) {
          using Nulls = ScanRequest::Filter::Nulls;
          const auto v = value(row, f.column);
          if (uses(Use::Min) && f.min) skip |= !v || v->as_int64() < f.min->value.as_int64();
          if (uses(Use::Max) && f.max) skip |= !v || v->as_int64() > f.max->value.as_int64();
          if (uses(Use::OneOf) && !f.one_of.empty()) skip |= !v || !std::ranges::count(f.one_of, *v);
          if (uses(Use::NoneOf) && !f.none_of.empty()) skip |= !v || std::ranges::count(f.none_of, *v);
          if (uses(Use::Nulls)) skip |= f.nulls == (v ? Nulls::Only : Nulls::None);
        }
        if (!skip) kept.push_back(row);
      }
      delivered = static_cast<int64_t>(kept.size());
      return std::make_shared<EventSource>(std::make_shared<Log>(), Narrow(kEvents, request.columns),
          [kept, columns = request.columns](int call) -> std::optional<Batch> {
            if (call) return {};
            return HostBatch(kept, columns);
          });
    };
  };
  for (const auto use : kUses) {
    Session session(runtime, 8 << 20);
    session.RegisterQuery("events", session.FromSource(kEvents, host(use)));
    for (const std::string where : {
             "n >= 95", "n < 7", "n BETWEEN 10 AND 20 AND day = 1", "n = 5", "n = 6", "id <> 3", "n IS NULL",
             "n IS NULL OR n > 90", "n > 50 AND name = '7'", "id > 90 AND n IS NULL", "n > 98 OR id < 2",
             "NOT (n < 90)", "n > 5 AND n < 3", "id >= 95 AND CAST(name AS INTEGER) = 7", "name = '7'", "name = ''",
             "name <> 'word'", "name <> 'word' AND name <> ''", "name = 'word' AND name = '7'", "name IS NULL",
             "name IS NOT NULL AND n IS NULL", "name IS NULL AND name = '7'", "name = '7' OR name IS NULL",
             "NOT (name = 'word')", "name = '7' AND n > 96", "n IS NULL AND n > 5"}) {
      for (const std::string rows_of : {"SELECT id FROM events WHERE " + where + " LIMIT 3",
                                        "SELECT id FROM (SELECT * FROM events LIMIT 97) WHERE " + where}) {
        if (Values(session.Sql(rows_of).Collect({.max_contexts = 1})) !=
            Values(memory.Sql(rows_of).Collect({.max_contexts = 1})))
          throw std::runtime_error("differs: " + rows_of);
      }
      const auto sql = "SELECT count(*) FROM events WHERE " + where;
      if (Values(session.Sql(sql).Collect()) != Values(memory.Sql(sql).Collect()))
        throw std::runtime_error("differs: " + sql);
      const auto page = "SELECT id FROM events WHERE " + where + " ORDER BY id LIMIT 4 OFFSET 1";
      if (Values(session.Sql(page).Collect()) != Values(memory.Sql(page).Collect()))
        throw std::runtime_error("differs: " + page);
    }
    // Rows 0 to 94 have text that is no number. That counts only if no other
    // condition drops them, whether the source sends them or not.
    CHECK(Values(session.Sql("SELECT count(*) FROM events WHERE CAST(name AS INTEGER) = 7 AND id >= 95").Collect()) == std::vector<Cell>{5});
    Fails(ErrorCode::Invalid, [&] {
      (void)session.Sql("SELECT count(*) FROM events WHERE CAST(name AS INTEGER) = 7 AND id >= 94").Collect();
    });
    // What the source sent, so that the answers above are not those of a source that ignores every hint.
    const auto sent = [&](const std::string& where) {
      (void)session.Sql("SELECT count(*) FROM events WHERE " + where).Collect();
      return delivered;
    };
    const auto expected = [use](std::map<Use, int64_t> by_member, int64_t everything) {
      return use == Use::Everything ? everything : by_member.contains(use) ? by_member.at(use) : 100;
    };
    CHECK(sent("n BETWEEN 11 AND 14") == expected({{Use::Min, 72}, {Use::Max, 12}, {Use::Nulls, 80}}, 4));
    CHECK(sent("name = '7'") == expected({{Use::OneOf, 5}, {Use::Nulls, 90}}, 5));
    CHECK(sent("name <> 'word'") == expected({{Use::NoneOf, 15}, {Use::Nulls, 90}}, 15));
    CHECK(sent("n IS NULL") == expected({{Use::Nulls, 20}}, 20));
  }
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
      {"row counts", RequestsWithoutColumnsNeedOnlyRowCounts},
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
      {"late cancel", ALateCancelPreventsTheFirstRead},
      {"same results", ResultsMatchAnInMemoryTable},
      {"estimates", EstimatesDecideWhichSideAJoinKeeps},
      {"join keys", JoinsTellTheSourceTheirKeys},
      {"join in a recursion", ARecursionTellsNothingOfItsRounds},
      {"other join keys", JoinBoundsOfOtherTypesAndLargeSides},
      {"join bounds and another reader", JoinBoundsNeedAReaderOfTheirOwn},
      {"join keys at the ends of a type", JoinBoundsAtTheEndsOfAType},
      {"repeated parts", RepeatedPartsOpenATableOnce},
      {"repeated unions of an endless table", ALimitOverRepeatedUnionsStopsAnEndlessTable},
      {"a chain of joins that ends early", AChainOfJoinsThatEndsEarlyOpensNothing},
      {"cancel before a join", ACancelReachesASourceThatWaitsForAJoin},
      {"hints", FiltersBecomeHints},
      {"timestamp hints", TimestampFilterHints},
      {"float hints", FloatFilterHints},
      {"skipped rows", SkippingRowsKeepsTheAnswer},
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
