// SPDX-License-Identifier: MIT
// Tests for public C++ Database (shared in-memory catalog across sessions):
// persistence across zero open sessions, temp/cancel isolation, closed-session
// listing, cancellation under catalog lock, Parquet hook isolation, foreign
// Arrow buffer lifetime, and worker-thread destruction.
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/catalog.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;

namespace {
constexpr uint64_t MiB = 1 << 20;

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

std::vector<int64_t> IntCol(const Table& table) {
  std::vector<int64_t> out;
  for (const auto& cell : Values(table)) {
    CHECK(cell.has_value());
    out.push_back(*cell);
  }
  return out;
}

Table MakeIntTable(std::string col, std::vector<int64_t> values) {
  Schema schema{{Field{std::move(col), Type::Int64, false, {}}}, {}};
  std::vector<Cell> cells;
  cells.reserve(values.size());
  for (int64_t v : values) cells.push_back(v);
  return Table::FromBatches(schema, {FixtureBatch(schema, {std::move(cells)})});
}

// 1. Issue #1638 core lifecycle: tables and views survive when zero sessions are open,
//    temp objects stay per-session, second database and standalone Session stay isolated.
void SharedLifecycleAndIsolation() {
  auto rt = MakeTestRuntime({4, 2, 256 * MiB});
  auto db = Database::Make(rt);
  {
    auto loader = db->Connect(16 * MiB);
    CHECK(loader->query_memory_limit() == 16 * MiB);
    loader->Execute("CREATE TABLE sales (amount BIGINT)");
    loader->Execute("INSERT INTO sales VALUES (10), (20)");
    loader->Execute("CREATE VIEW totals AS SELECT CAST(sum(amount) AS BIGINT) AS total FROM sales");
  }  // Zero sessions are open here.

  auto editor = db->Connect(16 * MiB);
  auto chart = db->Connect();  // Exercises the default 128 MiB budget against a 256 MiB runtime.
  editor->Execute("CREATE TEMP TABLE scratch AS SELECT 1 AS id");
  CHECK(IntCol(editor->Sql("SELECT id FROM scratch").Collect()) == std::vector<int64_t>{1});
  ExpectError(ErrorCode::Invalid, "scratch", [&] { (void)chart->Sql("SELECT id FROM scratch").Collect(); });
  CHECK(IntCol(chart->Sql("SELECT total FROM totals").Collect()) == std::vector<int64_t>{30});

  // Subsequent inserts from editor become visible to chart.
  editor->Execute("INSERT INTO sales VALUES (12)");
  CHECK(IntCol(chart->Sql("SELECT total FROM totals").Collect()) == std::vector<int64_t>{42});

  // A second database on the same runtime and a standalone Session start empty and isolated.
  auto db2 = Database::Make(rt);
  auto other = db2->Connect(16 * MiB);
  CHECK(other->ListTables().empty());
  ExpectError(ErrorCode::Invalid, "sales", [&] { (void)other->Sql("SELECT * FROM sales").Collect(); });

  Session standalone(rt, 16 * MiB);
  CHECK(standalone.ListTables().empty());
  standalone.Execute("CREATE TABLE sales (amount BIGINT)");
  standalone.Execute("INSERT INTO sales VALUES (999)");
  CHECK(IntCol(chart->Sql("SELECT total FROM totals").Collect()) == std::vector<int64_t>{42});
  CHECK(IntCol(standalone.Sql("SELECT CAST(sum(amount) AS BIGINT) FROM sales").Collect()) == std::vector<int64_t>{999});
}

// 2. Cancelling or closing one session leaves a demonstrably running query on another session alone.
void CancelAndCloseIsolation() {
  auto rt = MakeTestRuntime({4, 2, 128 * MiB});
  auto db = Database::Make(rt);
  {
    auto loader = db->Connect(16 * MiB);
    loader->Execute("CREATE TABLE items AS SELECT range AS id FROM range(0, 100)");
  }

  auto editor = db->Connect(16 * MiB);
  auto chart = db->Connect(16 * MiB);

  struct BlockingSource final : BatchSource {
    BlockingSource(Batch batch, std::latch& entered, std::latch& release)
        : batch_(std::move(batch)), entered_(entered), release_(release) {}
    const Schema& schema() const override { return batch_.schema(); }
    std::optional<Batch> Next() override {
      if (sent_) return std::nullopt;
      sent_ = true;
      entered_.count_down();
      release_.wait();
      if (cancelled_.load(std::memory_order_acquire)) throw EngineError(ErrorCode::Cancelled, "source cancelled");
      return batch_;
    }
    void RequestCancel() noexcept override { cancelled_.store(true, std::memory_order_release); }
    Batch batch_;
    std::latch& entered_;
    std::latch& release_;
    bool sent_ = false;
    std::atomic<bool> cancelled_{false};
  };

  Schema gate_schema{{Field{"k", Type::Int64, false, {}}}, {}};
  auto gate_batch = FixtureBatch(gate_schema, {{10, 20}});

  std::latch chart_entered{1}, chart_release{1};
  std::latch editor_entered{1}, editor_release{1};
  auto chart_src = std::make_shared<BlockingSource>(gate_batch, chart_entered, chart_release);
  auto editor_src = std::make_shared<BlockingSource>(gate_batch, editor_entered, editor_release);

  std::vector<int64_t> chart_values;
  std::string chart_err;
  std::thread chart_thread([&] {
    try {
      auto t = chart->Sql("SELECT CAST(sum(i.id) AS BIGINT) FROM items i JOIN gate g ON i.id = g.k",
                          {{"gate", chart->FromSource(chart_src)}})
                   .Collect();
      chart_values = IntCol(t);
    } catch (const std::exception& e) {
      chart_err = e.what();
    }
  });

  bool editor_cancelled = false;
  std::thread editor_thread([&] {
    try {
      (void)editor->Sql("SELECT CAST(sum(i.id) AS BIGINT) FROM items i JOIN gate g ON i.id = g.k",
                        {{"gate", editor->FromSource(editor_src)}})
          .Collect();
    } catch (const EngineError& e) {
      editor_cancelled = e.code() == ErrorCode::Cancelled;
    }
  });

  // Wait until BOTH queries are actively running inside their sources.
  chart_entered.wait();
  editor_entered.wait();

  // Cancel and close editor while chart is still mid-execution, then release chart.
  // Join both threads before asserting so an assertion failure cannot unwind with a joinable thread.
  editor->Cancel();
  editor_release.count_down();
  editor_thread.join();
  editor->Close();

  chart_release.count_down();
  chart_thread.join();

  CHECK(editor_cancelled);
  CHECK(chart_err.empty());
  CHECK(chart_values == std::vector<int64_t>{30});
}

// 3. Closed sessions on a shared database return an empty table list (even if other sessions
//    still own or add tables), and reject further operations.
void ClosedSessionDoesNotExposeSharedCatalog() {
  auto rt = MakeTestRuntime({2, 1, 64 * MiB});
  auto db = Database::Make(rt);
  auto a = db->Connect(16 * MiB);
  auto b = db->Connect(16 * MiB);

  a->Execute("CREATE TABLE t1 AS SELECT 1 AS x");
  CHECK(a->ListTables().size() == 1);
  CHECK(b->ListTables().size() == 1);

  a->Close();
  b->Execute("CREATE TABLE t2 AS SELECT 2 AS x");

  CHECK(a->ListTables().empty());
  ExpectError(ErrorCode::Invalid, "session is closed", [&] { (void)a->GetTableSchema("t1"); });
  ExpectError(ErrorCode::Invalid, "session is closed", [&] { (void)a->Sql("SELECT * FROM t1"); });
  CHECK(b->ListTables().size() == 2);
}

// 4. Surviving sessions outlive the Database handle; stored tables keep held_bytes elevated
//    and foreign Arrow buffers stay alive until Database and sessions are released.
void SessionOutlivesDatabaseAndMemoryRelease() {
  auto rt = MakeTestRuntime({2, 1, 64 * MiB});
  std::atomic<int> released{0};
  {
    auto db = Database::Make(rt);
    auto s = db->Connect(16 * MiB);
    s->Execute("CREATE TABLE big AS SELECT range AS id, repeat('x', 64) AS pad FROM range(0, 5000)");
    const auto held_with_table = rt->stats().held_bytes;
    CHECK(held_with_table > 0);

    // Import an external Arrow Int64 array with a custom release callback and register it into main.
    struct ExternalState {
      std::vector<int64_t> values;
      std::atomic<int>* released;
    };
    auto* state = new ExternalState{{7, 8, 9}, &released};
    auto* buffers = new const void*[2]{nullptr, state->values.data()};
    ArrowSchema arrow_schema{};
    arrow_schema.format = "l";
    arrow_schema.name = "v";
    arrow_schema.release = [](ArrowSchema* s) { s->release = nullptr; };
    ArrowArray arrow_array{};
    arrow_array.length = 3;
    arrow_array.null_count = 0;
    arrow_array.n_buffers = 2;
    arrow_array.buffers = buffers;
    arrow_array.private_data = state;
    arrow_array.release = [](ArrowArray* a) {
      auto* st = static_cast<ExternalState*>(a->private_data);
      st->released->fetch_add(1, std::memory_order_relaxed);
      delete[] a->buffers;
      delete st;
      a->release = nullptr;
    };
    auto* heap_child_schema = new ArrowSchema(arrow_schema);
    auto* heap_child_schemas = new ArrowSchema*[1]{heap_child_schema};
    ArrowSchema struct_schema{};
    struct_schema.format = "+s";
    struct_schema.n_children = 1;
    struct_schema.children = heap_child_schemas;
    struct_schema.release = [](ArrowSchema* s) {
      if (s->children) {
        if (s->children[0] && s->children[0]->release) s->children[0]->release(s->children[0]);
        delete s->children[0];
        delete[] s->children;
      }
      s->release = nullptr;
    };
    auto* heap_child_array = new ArrowArray(arrow_array);
    auto* heap_child_arrays = new ArrowArray*[1]{heap_child_array};
    auto* struct_buffers = new const void*[1]{nullptr};
    ArrowArray struct_array{};
    struct_array.length = 3;
    struct_array.null_count = 0;
    struct_array.n_buffers = 1;
    struct_array.buffers = struct_buffers;
    struct_array.n_children = 1;
    struct_array.children = heap_child_arrays;
    struct_array.release = [](ArrowArray* a) {
      if (a->children) {
        if (a->children[0] && a->children[0]->release) a->children[0]->release(a->children[0]);
        delete a->children[0];
        delete[] a->children;
      }
      delete[] a->buffers;
      a->release = nullptr;
    };

    {
      Batch batch = ImportArray(&struct_schema, &struct_array);
      s->RegisterTable("ext", Table::FromBatches(batch.schema(), {std::move(batch)}));
    }

    // Drop the Database handle while `s` remains alive.
    db.reset();
    CHECK(released.load() == 0);
    CHECK(IntCol(s->Sql("SELECT count(*) FROM big").Collect()) == std::vector<int64_t>{5000});
    CHECK(IntCol(s->Sql("SELECT CAST(sum(v) AS BIGINT) FROM ext").Collect()) == std::vector<int64_t>{24});
    s->Execute("CREATE TABLE added AS SELECT 99 AS z");
    CHECK(IntCol(s->Sql("SELECT z FROM added").Collect()) == std::vector<int64_t>{99});

    // A retained Query (even for SELECT 1) keeps the session's shared DatabaseCatalog alive
    // after the Database and Session are closed and destroyed.
    std::optional<Query> retained_query = s->Sql("SELECT 1");
    s->Close();
    s.reset();
    CHECK(released.load() == 0);
    CHECK(rt->stats().held_bytes > 0);
    retained_query.reset();
  }  // Once Database, sessions, and retained Query objects are gone, catalog tables are released.
  CHECK(released.load() == 1);
  CHECK(rt->stats().held_bytes == 0);
}

// 5. Validation errors: null runtime, closed runtime, zero query memory limit.
void ValidationAndClosedRuntime() {
  ExpectError(ErrorCode::Invalid, "runtime", [&] { (void)Database::Make(nullptr); });

  auto rt = MakeTestRuntime({2, 1, 64 * MiB});
  auto db = Database::Make(rt);
  ExpectError(ErrorCode::Invalid, "budget", [&] { (void)db->Connect(0); });

  rt->Close();
  ExpectError(ErrorCode::Invalid, "runtime is closed", [&] { (void)Database::Make(rt); });
  ExpectError(ErrorCode::Invalid, "runtime is closed", [&] { (void)db->Connect(); });
}

// 6. Cancellation re-check under DatabaseCatalog::mutex_ in DropVisible and DeclarePrimaryKey
//    (guards against a cancel arriving while waiting for the shared database lock).
void CancelCheckedUnderCatalogLock() {
  auto rt = MakeTestRuntime({2, 1, 64 * MiB});
  auto db = Database::Make(rt);
  auto a = db->Connect(16 * MiB);
  auto b = db->Connect(16 * MiB);
  a->RegisterTable("t", MakeIntTable("id", {1, 2, 3}));

  auto cat = detail::CatalogAccess::Get(*a);
  // First check (under SessionCatalog::admission_) sees false; second check (under DatabaseCatalog::mutex_) sees true.
  // Pass "main" explicitly so both calls reach the shared DatabaseCatalog rather than stopping in temp.
  {
    int calls = 0;
    auto flip_on_second = [&] { return ++calls >= 2; };
    ExpectError(ErrorCode::Cancelled, "", [&] {
      (void)cat->DropVisible("main", "t", CatalogObjectKind::Table, flip_on_second);
    });
    CHECK(calls == 2);
    // Table must NOT have been dropped!
    CHECK(IntCol(b->Sql("SELECT count(*) FROM t").Collect()) == std::vector<int64_t>{3});
  }
  {
    int calls = 0;
    auto flip_on_second = [&] { return ++calls >= 2; };
    ExpectError(ErrorCode::Cancelled, "", [&] {
      (void)cat->DeclarePrimaryKey("main", "t", {"id"}, flip_on_second);
    });
    CHECK(calls == 2);
    const auto obj = cat->database->Lookup("main", "t");
    CHECK(obj.has_value() && obj->primary_key.empty());
  }
}

// 7. RegisterTable/RegisterQuery/Parquet hook semantics across sessions.
void RegistrationAndFormatHooks() {
  auto rt = MakeTestRuntime({2, 1, 64 * MiB});
  auto db = Database::Make(rt);
  auto a = db->Connect(16 * MiB);
  auto b = db->Connect(16 * MiB);

  a->RegisterTable("shared_t", MakeIntTable("x", {10, 20}));
  CHECK(IntCol(b->Sql("SELECT CAST(sum(x) AS BIGINT) FROM shared_t").Collect()) == std::vector<int64_t>{30});

  // RegisterQuery stays temporary (session-local) and shadows shared_t only in `a`.
  a->RegisterQuery("shared_t", a->FromTable(MakeIntTable("x", {100})));
  CHECK(IntCol(a->Sql("SELECT CAST(sum(x) AS BIGINT) FROM shared_t").Collect()) == std::vector<int64_t>{100});
  CHECK(IntCol(b->Sql("SELECT CAST(sum(x) AS BIGINT) FROM shared_t").Collect()) == std::vector<int64_t>{30});

  // Registering another session's query must fail even on the same Database.
  ExpectError(ErrorCode::Invalid, "same session", [&] {
    b->RegisterQuery("cross", a->FromTable(MakeIntTable("x", {1})));
  });

#ifdef QUIXOTE_TEST_PARQUET
  const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
  const auto path = std::filesystem::temp_directory_path() /
      ("quixote_db_shared_" + std::to_string(stamp) + ".parquet");
  struct RemoveFile {
    std::filesystem::path p;
    ~RemoveFile() { std::error_code ec; std::filesystem::remove(p, ec); }
  } guard{path};
  (void)WriteParquet(a->Sql("SELECT range AS id FROM range(0, 5)"), path.string());
  RegisterParquet(*a, "pq_t", path.string());
  // `b` sees the registered Parquet entry, needs EnableParquetSql(*b) to scan it, and succeeds once enabled.
  ExpectError(ErrorCode::NotImplemented, "EnableParquetSql", [&] {
    (void)b->Sql("SELECT count(*) FROM pq_t").Collect();
  });
  EnableParquetSql(*b);
  CHECK(IntCol(b->Sql("SELECT count(*) FROM pq_t").Collect()) == std::vector<int64_t>{5});
#endif
}

// 8. Destroying the last Database handle and its sole-owned catalog from a runtime worker thread does not deadlock.
void DestroyDatabaseOnWorkerThread() {
  auto rt = MakeTestRuntime({2, 1, 64 * MiB});
  auto db = Database::Make(rt);
  auto s = db->Connect(16 * MiB);
  s->Execute("CREATE TABLE t AS SELECT 7 AS x");

  // Second database with no open sessions, so dropping it on the worker tears down its catalog and stored table.
  auto db_orphan = Database::Make(rt);
  std::weak_ptr<detail::DatabaseCatalog> weak_orphan_cat;
  {
    auto tmp = db_orphan->Connect(16 * MiB);
    tmp->Execute("CREATE TABLE orphan AS SELECT range AS id FROM range(0, 1000)");
    weak_orphan_cat = detail::CatalogAccess::Get(*tmp)->database;
  }
  CHECK(!weak_orphan_cat.expired());

  std::weak_ptr<Database> weak_db = db;
  std::weak_ptr<Database> weak_orphan_db = db_orphan;

  struct HoldDb final : BatchSource {
    HoldDb(Batch batch, std::shared_ptr<Database> db, std::shared_ptr<Database> orphan)
        : batch_(std::move(batch)), db_(std::move(db)), orphan_(std::move(orphan)) {}
    const Schema& schema() const override { return batch_.schema(); }
    std::optional<Batch> Next() override {
      if (sent_) return std::nullopt;
      sent_ = true;
      db_.reset();      // Last Database handle drops on worker thread while `s` keeps its catalog alive.
      orphan_.reset();  // Last owner of `orphan_` and its DatabaseCatalog tears down on worker thread.
      return batch_;
    }
    void RequestCancel() noexcept override {}
    Batch batch_;
    std::shared_ptr<Database> db_;
    std::shared_ptr<Database> orphan_;
    bool sent_ = false;
  };
  Schema sc{{Field{"k", Type::Int64, false, {}}}, {}};
  auto src = std::make_shared<HoldDb>(FixtureBatch(sc, {{1}}), std::move(db), std::move(db_orphan));
  CHECK(IntCol(s->FromSource(src).Collect()) == std::vector<int64_t>{1});
  CHECK(weak_db.expired());
  CHECK(weak_orphan_db.expired());
  CHECK(weak_orphan_cat.expired());
  CHECK(IntCol(s->Sql("SELECT x FROM t").Collect()) == std::vector<int64_t>{7});
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"shared lifecycle and isolation", SharedLifecycleAndIsolation},
      {"cancel and close isolation", CancelAndCloseIsolation},
      {"closed session does not expose shared catalog", ClosedSessionDoesNotExposeSharedCatalog},
      {"session outlives database and memory release", SessionOutlivesDatabaseAndMemoryRelease},
      {"validation and closed runtime", ValidationAndClosedRuntime},
      {"cancel checked under catalog lock", CancelCheckedUnderCatalogLock},
      {"registration and format hooks", RegistrationAndFormatHooks},
      {"destroy database on worker thread", DestroyDatabaseOnWorkerThread},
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
