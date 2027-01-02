// SPDX-License-Identifier: MIT
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <latch>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "run_test.h"
#include "test_platform.h"
#include "utf8.h"
#include "utf8_check.h"

using namespace quixote;

namespace {

std::vector<std::string> FormatRows(const Table& table) {
  std::vector<std::string> out;
  const auto& fields = table.schema().fields;
  for (const auto& batch : table.batches()) {
    const auto cols = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      std::string line;
      for (size_t c = 0; c < cols.size(); ++c) {
        if (c > 0) line.push_back('|');
        const auto& col = cols[c];
        const uint64_t pos = col.offset + r;
        const bool valid =
            col.validity.size() == 0 ||
            ((static_cast<uint8_t>(col.validity.data()[pos >> 3]) >> (pos & 7)) & 1) != 0;
        if (!valid) {
          line += "null";
        } else if (fields[c].type.id() == TypeId::Int64) {
          int64_t v = 0;
          std::memcpy(&v, col.values.data() + pos * sizeof(int64_t), sizeof(int64_t));
          line += std::to_string(v);
        } else if (fields[c].type.id() == TypeId::Float64) {
          double v = 0;
          std::memcpy(&v, col.values.data() + pos * sizeof(double), sizeof(double));
          line += std::to_string(v);
        } else if (fields[c].type.id() == TypeId::Utf8) {
          line += detail::StringAt(col, r).value();
        } else {
          line += "?";
        }
      }
      out.push_back(std::move(line));
    }
  }
  return out;
}

int64_t SingleInt64(const Table& table, size_t col = 0) {
  CHECK(table.num_rows() == 1);
  CHECK(!table.batches().empty());
  const auto cols = detail::Columns(table.batches().front());
  CHECK(table.schema().fields[col].type.id() == TypeId::Int64);
  int64_t v = 0;
  std::memcpy(&v, cols[col].values.data() + cols[col].offset * sizeof(int64_t), sizeof(int64_t));
  return v;
}

void TestDefaultPermissionAndSessionIsolation() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 64ULL << 20;
  opts.kept_memory_limit = 0;
  auto rt = Runtime::Make(opts);

  Session restricted(rt, 16ULL << 20);
  Session permitted(rt, 32ULL << 20);
  CHECK(!restricted.runtime_diagnostics());
  CHECK(!permitted.runtime_diagnostics());
  permitted.SetRuntimeDiagnostics(true);
  CHECK(!restricted.runtime_diagnostics());
  CHECK(permitted.runtime_diagnostics());

  // Restricted session fails with a clear error naming the setter for runtime-wide functions.
  for (const char* fn : {"quixote_memory", "quixote_spill"}) {
    bool threw = false;
    try {
      (void)restricted.Sql(std::string("SELECT * FROM ") + fn + "()").Collect();
    } catch (const EngineError& e) {
      threw = e.code() == ErrorCode::Invalid &&
              std::string(e.what()).find("Session::SetRuntimeDiagnostics(true)") != std::string::npos;
    }
    CHECK(threw);
  }

  // Restricted session sees only its own session settings in quixote_settings().
  const auto restricted_settings = FormatRows(
      restricted.Sql("SELECT name, value, scope, unit FROM quixote_settings() ORDER BY scope, name").Collect());
  const std::vector<std::string> expected_restricted = {
      "query_memory_limit|" + std::to_string(16ULL << 20) + "|session|bytes",
      "runtime_diagnostics|false|session|boolean",
  };
  CHECK(restricted_settings == expected_restricted);

  // Permitted session sees both runtime and session settings, plus memory and spill rows.
  const auto permitted_settings = FormatRows(
      permitted.Sql("SELECT name, value, scope, unit FROM quixote_settings() ORDER BY scope, name").Collect());
  const std::vector<std::string> expected_permitted = {
      "cpu_threads|2|runtime|count",
      "io_threads|1|runtime|count",
      "kept_memory_limit|0|runtime|bytes",
      "max_spill_bytes|0|runtime|bytes",
      "memory_limit|" + std::to_string(64ULL << 20) + "|runtime|bytes",
      "spill_enabled|false|runtime|boolean",
      "query_memory_limit|" + std::to_string(32ULL << 20) + "|session|bytes",
      "runtime_diagnostics|true|session|boolean",
  };
  CHECK(permitted_settings == expected_permitted);

  CHECK(permitted.Sql("SELECT * FROM quixote_memory()").Collect().num_rows() == 1);
  CHECK(permitted.Sql("SELECT * FROM quixote_spill()").Collect().num_rows() == 1);
}

void TestFreshSnapshotsAndRevocation() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 64ULL << 20;
  opts.kept_memory_limit = 0;
  auto rt = Runtime::Make(opts);
  Session session(rt, 16ULL << 20);
  session.SetRuntimeDiagnostics(true);

  // Prepare both a Query and VIEWs once; each execution must capture a fresh snapshot.
  const auto prepared_mem = session.Sql("SELECT held_bytes, peak_held_bytes FROM quixote_memory()");
  const auto prepared_settings = session.Sql(
      "SELECT count(*) FROM quixote_settings() WHERE scope = 'runtime'");
  session.Execute("CREATE VIEW v_mem AS SELECT held_bytes, peak_held_bytes FROM quixote_memory()");
  session.Execute("CREATE VIEW v_spill AS SELECT max_spill_bytes FROM quixote_spill()");
  const auto prepared_v_mem = session.Sql("SELECT held_bytes, peak_held_bytes FROM v_mem");
  const auto prepared_v_spill = session.Sql("SELECT max_spill_bytes FROM v_spill");

  {
    const auto initial_stats = rt->stats();
    const auto t0 = prepared_mem.Collect();
    CHECK(SingleInt64(t0, 0) == static_cast<int64_t>(initial_stats.held_bytes));
    CHECK(SingleInt64(prepared_settings.Collect()) == 6);
    CHECK(SingleInt64(prepared_v_spill.Collect()) == 0);
  }

  // Capture a clean baseline immediately before holding a small result table, and verify that
  // the already-prepared Query and VIEW see the live increase and subsequent drop.
  const auto before_stats = rt->stats();
  {
    const auto held = session.Sql("SELECT i, CAST(i AS VARCHAR) AS s FROM range(0, 2000) AS r(i)").Collect();
    const auto during_stats = rt->stats();
    CHECK(during_stats.held_bytes > before_stats.held_bytes);

    const auto t1 = prepared_mem.Collect();
    const auto v1 = prepared_v_mem.Collect();
    CHECK(SingleInt64(t1, 0) >= static_cast<int64_t>(during_stats.held_bytes));
    CHECK(SingleInt64(v1, 0) >= static_cast<int64_t>(during_stats.held_bytes));
    CHECK(SingleInt64(t1, 1) >= static_cast<int64_t>(during_stats.peak_held_bytes));
  }

  // After releasing `held`, held_bytes drops back while peak_held_bytes remains elevated.
  const auto after_stats = rt->stats();
  const auto t2 = prepared_mem.Collect();
  CHECK(SingleInt64(t2, 0) < SingleInt64(t2, 1));
  CHECK(SingleInt64(t2, 0) == static_cast<int64_t>(after_stats.held_bytes));
  CHECK(SingleInt64(t2, 1) >= static_cast<int64_t>(after_stats.peak_held_bytes));

  // Revoking runtime diagnostics immediately blocks already-prepared queries and views
  // (for both quixote_memory and quixote_spill) as well as newly planned ones.
  session.SetRuntimeDiagnostics(false);
  CHECK(SingleInt64(prepared_settings.Collect()) == 0);
  for (const auto& check_fn : {
           std::function<void()>([&] { (void)prepared_mem.Collect(); }),
           std::function<void()>([&] { (void)prepared_v_mem.Collect(); }),
           std::function<void()>([&] { (void)prepared_v_spill.Collect(); }),
           std::function<void()>([&] { (void)session.Sql("SELECT * FROM v_mem").Collect(); }),
           std::function<void()>([&] { (void)session.Sql("SELECT * FROM v_spill").Collect(); }),
       }) {
    bool rejected = false;
    try {
      check_fn();
    } catch (const EngineError& e) {
      rejected = e.code() == ErrorCode::Invalid &&
                 std::string(e.what()).find("Session::SetRuntimeDiagnostics(true)") != std::string::npos;
    }
    CHECK(rejected);
  }
}

void TestSpillSettingsHideDirectoryPath() {
  const auto dir = MakeTestDirectory("quixote-diag-secret-spill");
  struct Cleanup {
    std::filesystem::path p;
    ~Cleanup() {
      std::error_code ec;
      std::filesystem::remove_all(p, ec);
    }
  } cleanup{dir};

  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 8ULL << 20;
  opts.kept_memory_limit = 0;
  opts.spill_directory = dir;
  opts.max_spill_bytes = 128ULL << 20;
  auto rt = Runtime::Make(opts);
  Session session(rt, 2ULL << 20);
  session.SetRuntimeDiagnostics(true);

  const auto rows = FormatRows(session.Sql("SELECT name, value, scope, unit FROM quixote_settings() ORDER BY name").Collect());
  const std::string dir_name = dir.filename().string();
  const std::string dir_path = dir.string();
  bool saw_spill_enabled = false;
  bool saw_max_spill = false;
  for (const auto& line : rows) {
    CHECK(line.find(dir_name) == std::string::npos);
    CHECK(line.find(dir_path) == std::string::npos);
    if (line == "spill_enabled|true|runtime|boolean") saw_spill_enabled = true;
    if (line == "max_spill_bytes|" + std::to_string(128ULL << 20) + "|runtime|bytes") saw_max_spill = true;
  }
  CHECK(saw_spill_enabled);
  CHECK(saw_max_spill);

  // Trigger a small spill via a streamed full sort under a tight per-query limit, then compare quixote_spill() with Runtime::stats().
  auto stream = session.Sql("SELECT i, repeat('x', 128) AS s FROM range(0, 60000) AS r(i) ORDER BY i % 97, i DESC")
                    .Stream({.memory_limit = 2ULL << 20});
  while (stream.Next().has_value()) {}
  const auto st = rt->stats();
  const auto spill_tbl = session.Sql(
      "SELECT spilled_bytes, peak_spilled_bytes, total_spilled_bytes, max_spill_bytes FROM quixote_spill()").Collect();
  CHECK(SingleInt64(spill_tbl, 0) == static_cast<int64_t>(st.spilled_bytes));
  CHECK(SingleInt64(spill_tbl, 1) == static_cast<int64_t>(st.peak_spilled_bytes));
  CHECK(SingleInt64(spill_tbl, 2) == static_cast<int64_t>(st.total_spilled_bytes));
  CHECK(SingleInt64(spill_tbl, 3) == static_cast<int64_t>(128ULL << 20));
  CHECK(st.total_spilled_bytes > 0);
}

void TestAccountingReservedNamesAndClosedSession() {
  RuntimeOptions opts;
  opts.cpu_threads = 1;
  opts.io_threads = 1;
  opts.memory_limit = 32ULL << 20;
  opts.kept_memory_limit = 0;
  auto rt = Runtime::Make(opts);
  Session session(rt, 8ULL << 20);
  session.SetRuntimeDiagnostics(true);

  // Diagnostics output is charged to the query budget with zero imported memory.
  {
    const auto tbl = session.Sql("SELECT * FROM quixote_settings()").Collect();
    const auto st = rt->stats();
    CHECK(st.imported_logical_bytes == 0);
    CHECK(st.held_bytes > 0);
  }
  CHECK(rt->stats().held_bytes == 0);
  {
    const auto tbl = session.Sql("SELECT * FROM quixote_queries()").Collect();
    const auto st = rt->stats();
    CHECK(st.imported_logical_bytes == 0);
    CHECK(st.held_bytes > 0);
  }
  CHECK(rt->stats().held_bytes == 0);

  // Built-in diagnostics names cannot be shadowed by host table functions.
  TableFunction tf;
  tf.bind = [](const BindContext&, const TableFunctionCall&) -> Query {
    throw EngineError(ErrorCode::Internal, "unreachable");
  };
  for (const char* name : {"quixote_memory", "quixote_queries", "quixote_spill", "quixote_settings"}) {
    bool rejected = false;
    try {
      session.RegisterTableFunction(name, tf);
    } catch (const EngineError& e) {
      rejected = e.code() == ErrorCode::Invalid;
    }
    CHECK(rejected);
  }

  // Closed session rejects SetRuntimeDiagnostics without altering the stored setting.
  session.Close();
  bool closed_rejected = false;
  try {
    session.SetRuntimeDiagnostics(false);
  } catch (const EngineError& e) {
    closed_rejected = e.code() == ErrorCode::Invalid;
  }
  CHECK(closed_rejected);
  CHECK(session.runtime_diagnostics());
}

class GatedSource final : public BatchSource {
 public:
  GatedSource(Batch batch, std::latch& entered, std::latch& release)
      : batch_(std::move(batch)), entered_(entered), release_(release) {}

  const Schema& schema() const override { return batch_.schema(); }

  std::optional<Batch> Next() override {
    if (done_) return std::nullopt;
    done_ = true;
    entered_.count_down();
    release_.wait();
    return batch_;
  }

  void RequestCancel() noexcept override {}

 private:
  Batch batch_;
  std::latch& entered_;
  std::latch& release_;
  bool done_ = false;
};

struct QueryRow {
  int64_t execution_id = 0;
  int64_t session_id = 0;
  std::string state;
  double elapsed_ms = 0;
  double admission_wait_ms = 0;
  int64_t memory_limit = 0;
  int64_t reserved_bytes = 0;
  std::string tag;
};

std::vector<QueryRow> ReadQueryRows(const Table& table) {
  std::vector<QueryRow> out;
  for (const auto& batch : table.batches()) {
    const auto cols = detail::Columns(batch);
    CHECK(cols.size() == 8);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      auto read_i64 = [&](size_t c) {
        int64_t v = 0;
        std::memcpy(&v, cols[c].values.data() + (cols[c].offset + r) * sizeof(int64_t), sizeof(int64_t));
        return v;
      };
      auto read_f64 = [&](size_t c) {
        double v = 0;
        std::memcpy(&v, cols[c].values.data() + (cols[c].offset + r) * sizeof(double), sizeof(double));
        return v;
      };
      out.push_back({
          read_i64(0),
          read_i64(1),
          std::string(detail::StringAt(cols[2], r).value()),
          read_f64(3),
          read_f64(4),
          read_i64(5),
          read_i64(6),
          std::string(detail::StringAt(cols[7], r).value()),
      });
    }
  }
  return out;
}

const QueryRow* FindByTag(const std::vector<QueryRow>& rows, std::string_view tag) {
  for (const auto& row : rows) {
    if (row.tag == tag) return &row;
  }
  return nullptr;
}

Batch SampleBatch(Session& session, std::string_view sql) {
  const auto tbl = session.Sql(sql).Collect();
  return tbl.batches().front();
}

void TestQueriesSessionIsolationViewsAndRevocation() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 64ULL << 20;
  opts.kept_memory_limit = 0;
  auto rt = Runtime::Make(opts);
  auto db = Database::Make(rt);
  auto restricted = db->Connect(8ULL << 20);
  auto permitted = db->Connect(8ULL << 20);
  permitted->SetRuntimeDiagnostics(true);

  const Batch sample = SampleBatch(*restricted, "SELECT CAST(1 AS BIGINT) AS v");
  std::latch entered_a{1}, release_a{1};
  std::latch entered_b{1}, release_b{1};

  auto stream_a = restricted->FromSource(std::make_shared<GatedSource>(sample, entered_a, release_a))
                      .Stream({.memory_limit = 4ULL << 20, .tag = "session_a_work"});
  auto stream_b = permitted->FromSource(std::make_shared<GatedSource>(sample, entered_b, release_b))
                      .Stream({.memory_limit = 5ULL << 20, .tag = "session_b_work"});
  const uint64_t exec_a = stream_a.execution_id();
  const uint64_t exec_b = stream_b.execution_id();

  std::thread reader_a([&] { while (stream_a.Next()) {} });
  std::thread reader_b([&] { while (stream_b.Next()) {} });
  entered_a.wait();
  entered_b.wait();

  constexpr const char* kSelectAll =
      "SELECT execution_id, session_id, state, elapsed_ms, admission_wait_ms, "
      "memory_limit, reserved_bytes, tag FROM quixote_queries() ORDER BY execution_id";

  // Default session sees only its own in-flight executions (the active stream and this query).
  {
    const auto rows = ReadQueryRows(restricted->Sql(kSelectAll).Collect({.tag = "restricted_diag"}));
    CHECK(rows.size() == 2);
    for (const auto& row : rows) CHECK(row.session_id == static_cast<int64_t>(restricted->id()));
    const auto* a = FindByTag(rows, "session_a_work");
    const auto* self = FindByTag(rows, "restricted_diag");
    CHECK(a != nullptr && self != nullptr);
    CHECK(FindByTag(rows, "session_b_work") == nullptr);
    CHECK(a->execution_id == static_cast<int64_t>(exec_a));
    CHECK(a->state == "admitted");
    CHECK(std::isfinite(a->elapsed_ms) && a->elapsed_ms >= 0.0);
    CHECK(std::isfinite(a->admission_wait_ms) && a->admission_wait_ms >= 0.0);
    CHECK(a->admission_wait_ms <= a->elapsed_ms);
    CHECK(a->memory_limit == static_cast<int64_t>(4ULL << 20));
    CHECK(a->reserved_bytes == static_cast<int64_t>(4ULL << 20));
    CHECK(self->state == "admitted");
    CHECK(self->execution_id > static_cast<int64_t>(exec_b));
  }

  // Permitted session sees executions across all sessions on the runtime.
  const auto prepared_permitted = permitted->Sql(kSelectAll);
  {
    const auto rows = ReadQueryRows(prepared_permitted.Collect({.tag = "permitted_diag"}));
    CHECK(rows.size() == 3);
    const auto* a = FindByTag(rows, "session_a_work");
    const auto* b = FindByTag(rows, "session_b_work");
    const auto* self = FindByTag(rows, "permitted_diag");
    CHECK(a != nullptr && b != nullptr && self != nullptr);
    CHECK(a->execution_id == static_cast<int64_t>(exec_a));
    CHECK(a->session_id == static_cast<int64_t>(restricted->id()));
    CHECK(b->execution_id == static_cast<int64_t>(exec_b));
    CHECK(b->session_id == static_cast<int64_t>(permitted->id()));
    CHECK(b->memory_limit == static_cast<int64_t>(5ULL << 20));
    CHECK(b->reserved_bytes == static_cast<int64_t>(5ULL << 20));
  }

  // Shared view created by a permitted session still enforces the reader's session scope.
  permitted->Execute("CREATE VIEW v_queries AS SELECT execution_id, session_id, state, tag FROM quixote_queries()");
  {
    const auto rows = FormatRows(restricted->Sql("SELECT session_id, tag FROM v_queries ORDER BY tag").Collect({.tag = "via_view"}));
    const std::string sid = std::to_string(restricted->id());
    const std::vector<std::string> expected = {sid + "|session_a_work", sid + "|via_view"};
    CHECK(rows == expected);
  }

  // Revoking runtime diagnostics immediately narrows already-prepared queries to own-session scope.
  permitted->SetRuntimeDiagnostics(false);
  {
    const auto rows = ReadQueryRows(prepared_permitted.Collect({.tag = "after_revoke"}));
    CHECK(rows.size() == 2);
    for (const auto& row : rows) CHECK(row.session_id == static_cast<int64_t>(permitted->id()));
    CHECK(FindByTag(rows, "session_a_work") == nullptr);
    CHECK(FindByTag(rows, "session_b_work") != nullptr);
    CHECK(FindByTag(rows, "after_revoke") != nullptr);
  }

  release_a.count_down();
  release_b.count_down();
  reader_a.join();
  reader_b.join();
}

void TestQueriesQueuedAndStoppingStates() {
  // Verify "queued" state via a build-side gated join so the diagnostic scan opens
  // only after a second query is waiting in admission.
  {
    RuntimeOptions opts;
    opts.cpu_threads = 2;
    opts.io_threads = 1;
    opts.memory_limit = 8ULL << 20;
    opts.kept_memory_limit = 0;
    auto rt = Runtime::Make(opts);
    Session observer(rt, 4ULL << 20);
    Session waiter(rt, 6ULL << 20);
    observer.SetRuntimeDiagnostics(true);

    const Batch gate_batch = SampleBatch(observer, "SELECT CAST(0 AS BIGINT) AS v");
    std::latch gate_entered{1}, gate_release{1};
    auto gate = std::make_shared<GatedSource>(gate_batch, gate_entered, gate_release);
    observer.RegisterQuery("gate", observer.FromSource(gate));

    std::atomic<bool> observed_queued{false};
    std::thread obs_thread([&] {
      const auto tbl = observer.Sql(
          "SELECT execution_id, session_id, state, elapsed_ms, admission_wait_ms, "
          "memory_limit, reserved_bytes, tag "
          "FROM quixote_queries() WHERE execution_id > (SELECT MAX(v) FROM gate)")
          .Collect({.memory_limit = 4ULL << 20, .tag = "observer"});
      const auto rows = ReadQueryRows(tbl);
      const auto* q = FindByTag(rows, "queued_work");
      if (q != nullptr && q->state == "queued" && q->reserved_bytes == 0 &&
          q->session_id == static_cast<int64_t>(waiter.id()) &&
          q->memory_limit == static_cast<int64_t>(6ULL << 20) &&
          std::isfinite(q->admission_wait_ms) && q->admission_wait_ms >= 0.0) {
        observed_queued.store(true, std::memory_order_release);
      }
    });
    gate_entered.wait();

    // Register the waiter synchronously via Stream() so it is immediately queued
    // without polling, then release the gate and drain the waiter. With a profile it does not begin
    // with a small part of its memory.
    auto queued_stream =
        waiter.Sql("SELECT 1").Stream({.memory_limit = 6ULL << 20, .profile = true, .tag = "queued_work"});
    bool saw_queued = false;
    for (const auto& info : rt->Executions()) {
      if (info.tag == "queued_work" && info.state == ExecutionState::Queued) saw_queued = true;
    }
    CHECK(saw_queued);
    gate_release.count_down();
    obs_thread.join();
    while (queued_stream.Next()) {}
    CHECK(observed_queued.load(std::memory_order_acquire));
  }

  // Verify "stopping" state while a cancelled query waits for its host source to return.
  {
    RuntimeOptions opts;
    opts.cpu_threads = 2;
    opts.io_threads = 1;
    opts.memory_limit = 32ULL << 20;
    opts.kept_memory_limit = 0;
    auto rt = Runtime::Make(opts);
    Session worker(rt, 4ULL << 20);
    Session observer(rt, 4ULL << 20);
    observer.SetRuntimeDiagnostics(true);

    const Batch sample = SampleBatch(worker, "SELECT CAST(1 AS BIGINT) AS v");
    std::latch entered{1}, release{1};
    auto stream = worker.FromSource(std::make_shared<GatedSource>(sample, entered, release))
                      .Stream({.memory_limit = 4ULL << 20, .tag = "stopping_work"});
    std::thread reader([&] {
      try {
        while (stream.Next()) {}
      } catch (const EngineError&) {
      }
    });
    entered.wait();
    worker.Cancel();

    const auto rows = ReadQueryRows(observer.Sql(
        "SELECT execution_id, session_id, state, elapsed_ms, admission_wait_ms, "
        "memory_limit, reserved_bytes, tag FROM quixote_queries() WHERE tag = 'stopping_work'").Collect());
    CHECK(rows.size() == 1);
    CHECK(rows[0].state == "stopping");
    CHECK(rows[0].session_id == static_cast<int64_t>(worker.id()));

    release.count_down();
    reader.join();
  }
}

void TestQueriesInvalidUtf8TagAndBudgetedProjection() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 32ULL << 20;
  opts.kept_memory_limit = 0;
  auto rt = Runtime::Make(opts);
  Session worker(rt, 8ULL << 20);
  Session observer(rt, 8ULL << 20);
  observer.SetRuntimeDiagnostics(true);

  const Batch sample = SampleBatch(worker, "SELECT CAST(1 AS BIGINT) AS v");
  std::latch entered_bad{1}, release_bad{1};
  std::latch entered_big{1}, release_big{1};

  // Non-UTF-8 bytes (invalid bytes, overlong C0 AF, UTF-16 surrogate ED A0 80) mixed with valid UTF-8.
  const std::string bad_tag = "bad\xFF\xFE\xC0\xAF\xED\xA0\x80" "caf\xC3\xA9";
  const std::string big_tag(2ULL << 20, 'x');

  auto bad_stream = worker.FromSource(std::make_shared<GatedSource>(sample, entered_bad, release_bad))
                        .Stream({.memory_limit = 4ULL << 20, .tag = bad_tag});
  auto big_stream = worker.FromSource(std::make_shared<GatedSource>(sample, entered_big, release_big))
                        .Stream({.memory_limit = 4ULL << 20, .tag = big_tag});
  const int64_t bad_id = static_cast<int64_t>(bad_stream.execution_id());

  std::thread bad_reader([&] { while (bad_stream.Next()) {} });
  std::thread big_reader([&] { while (big_stream.Next()) {} });
  entered_bad.wait();
  entered_big.wait();

  // Invalid UTF-8 bytes in a C++ tag are sanitized to valid UTF-8 (U+FFFD replacements).
  {
    const auto rows = ReadQueryRows(observer.Sql(
        "SELECT execution_id, session_id, state, elapsed_ms, admission_wait_ms, "
        "memory_limit, reserved_bytes, tag FROM quixote_queries() WHERE execution_id = " +
        std::to_string(bad_id)).Collect());
    CHECK(rows.size() == 1);
    const std::string& got = rows[0].tag;
    CHECK(detail::ValidUtf8(reinterpret_cast<const uint8_t*>(got.data()), got.size()));
    const std::string expected =
        std::string("bad") + "\xEF\xBF\xBD\xEF\xBF\xBD\xEF\xBF\xBD\xEF\xBF\xBD"
        "\xEF\xBF\xBD\xEF\xBF\xBD\xEF\xBF\xBD" + "caf\xC3\xA9";
    CHECK(got == expected);
  }

  // Projection that omits `tag` does not copy or charge the 2 MiB tag under a 1 MiB query budget.
  {
    const auto tbl = observer.Sql("SELECT count(*) FROM quixote_queries()")
                         .Collect({.memory_limit = 1ULL << 20});
    CHECK(FormatRows(tbl) == std::vector<std::string>{"3"});
  }

  // Projecting the 2 MiB tag charges the diagnostic query's budget and fails under a 1 MiB limit.
  {
    bool hit_limit = false;
    try {
      (void)observer.Sql("SELECT tag FROM quixote_queries()").Collect({.memory_limit = 1ULL << 20});
    } catch (const EngineError& e) {
      hit_limit = (e.code() == ErrorCode::ResourceLimit);
    }
    CHECK(hit_limit);
  }

  release_bad.count_down();
  release_big.count_down();
  bad_reader.join();
  big_reader.join();
}

void TestQueriesSessionScopedTightBudgetIgnoresUnrelatedQueued() {
  RuntimeOptions opts;
  opts.cpu_threads = 2;
  opts.io_threads = 1;
  opts.memory_limit = 16ULL << 20;
  opts.kept_memory_limit = 0;
  auto rt = Runtime::Make(opts);
  Session holder(rt, 16ULL << 20);
  Session other(rt, 8ULL << 20);
  Session observer(rt, 4ULL << 20);  // Session-restricted (default).

  const Batch sample = SampleBatch(holder, "SELECT CAST(1 AS BIGINT) AS v");
  std::latch entered{1}, release{1};
  auto blocker = holder.FromSource(std::make_shared<GatedSource>(sample, entered, release))
                     .Stream({.memory_limit = 15ULL << 20, .tag = "blocker"});
  std::thread holder_thread([&] { while (blocker.Next()) {} });
  entered.wait();

  // Queue many unrelated executions on another session so reserving for all queries
  // would exceed the observer's 128 KiB budget even though it only sees itself.
  std::vector<ResultStream> queued;
  queued.reserve(2500);
  for (int i = 0; i < 2500; ++i) {
    queued.push_back(other.Sql("SELECT 1").Stream({.memory_limit = 4ULL << 20}));
  }

  const auto tbl = observer.Sql("SELECT count(*) FROM quixote_queries()")
                       .Collect({.memory_limit = 128ULL << 10});
  CHECK(FormatRows(tbl) == std::vector<std::string>{"1"});

  other.Cancel();
  for (auto& s : queued) s.Close();
  queued.clear();
  release.count_down();
  holder_thread.join();
}

}  // namespace

int main() {
  RUN(TestDefaultPermissionAndSessionIsolation());
  RUN(TestFreshSnapshotsAndRevocation());
  RUN(TestSpillSettingsHideDirectoryPath());
  RUN(TestAccountingReservedNamesAndClosedSession());
  RUN(TestQueriesSessionIsolationViewsAndRevocation());
  RUN(TestQueriesQueuedAndStoppingStates());
  RUN(TestQueriesInvalidUtf8TagAndBudgetedProjection());
  RUN(TestQueriesSessionScopedTightBudgetIgnoresUnrelatedQueued());
}
