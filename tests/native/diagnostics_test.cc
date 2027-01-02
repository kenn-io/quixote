// SPDX-License-Identifier: MIT
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "run_test.h"
#include "test_platform.h"
#include "utf8.h"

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

  // Built-in diagnostics names cannot be shadowed by host table functions.
  TableFunction tf;
  tf.bind = [](const BindContext&, const TableFunctionCall&) -> Query {
    throw EngineError(ErrorCode::Internal, "unreachable");
  };
  for (const char* name : {"quixote_memory", "quixote_spill", "quixote_settings"}) {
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

}  // namespace

int main() {
  RUN(TestDefaultPermissionAndSessionIsolation());
  RUN(TestFreshSnapshotsAndRevocation());
  RUN(TestSpillSettingsHideDirectoryPath());
  RUN(TestAccountingReservedNamesAndClosedSession());
}
