// SPDX-License-Identifier: MIT
// Optional external C++ catalog enumeration across information_schema, catalog-scoped SHOW TABLES, and ADBC GetObjects.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "small_stack.h"
#include "sql/ast.h"

#ifdef QUIXOTE_TEST_ADBC
#include "adbc/internal.h"
#include "nanoarrow/nanoarrow.h"
#endif

using namespace quixote;

namespace {

struct RecordedFilter {
  std::string method;
  std::optional<std::string> schema;
  std::optional<std::string> table;
  int64_t snapshot_version = 0;
};

struct TableDef {
  std::string schema;
  std::string name;
  CatalogObjectKind kind = CatalogObjectKind::Table;
  bool insertable = false;
  std::optional<std::string> view_definition;
  Schema table_schema;
};

// An opted-in catalog with snapshots, batched emission, and call recording.
class EnumerableCatalog : public Catalog {
 public:
  std::atomic<int> begin_calls = 0;
  std::atomic<int> resolve_calls = 0;
  std::atomic<int> emitted_batches = 0;
  size_t batch_size = 2;
  bool use_transactions = true;
  bool allow_resolve = false;
  std::function<void(const BindContext&, const std::string&)> on_list;
  std::function<void()> after_list_tables;

  void SetSnapshot(int64_t version, std::vector<std::string> schemas, std::vector<TableDef> tables) {
    std::lock_guard lock(mutex_);
    version_ = version;
    schemas_ = std::move(schemas);
    tables_ = std::move(tables);
  }

  std::vector<RecordedFilter> TakeCalls() {
    std::lock_guard lock(mutex_);
    return std::exchange(calls_, {});
  }

  bool SupportsListing() const noexcept override { return true; }

  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    ++begin_calls;
    if (!use_transactions) return {};
    std::lock_guard lock(mutex_);
    return std::make_shared<SnapshotTx>(*this, version_, schemas_, tables_);
  }

  std::optional<Query> ResolveTable(const BindContext&, const TableName&) override {
    ++resolve_calls;
    throw EngineError(ErrorCode::Internal, "ResolveTable must not be called during metadata discovery");
  }

  void ListSchemas(const BindContext& ctx, const CatalogListFilter& filter,
                   const std::function<bool(std::span<const CatalogSchemaInfo>)>& emit) override {
    int64_t ver;
    std::vector<std::string> schemas;
    {
      std::lock_guard lock(mutex_);
      ver = version_;
      schemas = schemas_;
    }
    EmitSchemas(ctx, ver, schemas, filter, emit);
  }

  void ListTables(const BindContext& ctx, const CatalogListFilter& filter,
                  const std::function<bool(std::span<const CatalogTableInfo>)>& emit) override {
    int64_t ver;
    std::vector<TableDef> tables;
    {
      std::lock_guard lock(mutex_);
      ver = version_;
      tables = tables_;
    }
    EmitTables(ctx, ver, tables, filter, emit);
  }

  void ListColumns(const BindContext& ctx, const CatalogListFilter& filter,
                   const std::function<bool(std::span<const CatalogTableColumns>)>& emit) override {
    int64_t ver;
    std::vector<TableDef> tables;
    {
      std::lock_guard lock(mutex_);
      ver = version_;
      tables = tables_;
    }
    EmitColumns(ctx, ver, tables, filter, emit);
  }

 private:
  class SnapshotTx final : public CatalogTransaction {
   public:
    SnapshotTx(EnumerableCatalog& owner, int64_t version, std::vector<std::string> schemas,
               std::vector<TableDef> tables)
        : owner_(owner), version_(version), schemas_(std::move(schemas)), tables_(std::move(tables)) {}

    std::optional<Query> ResolveTable(const BindContext& ctx, const TableName&) override {
      ++owner_.resolve_calls;
      if (owner_.allow_resolve) return ctx.session().Sql("SELECT 1 AS x");
      throw EngineError(ErrorCode::Internal, "ResolveTable must not be called during metadata discovery");
    }
    void ListSchemas(const BindContext& ctx, const CatalogListFilter& filter,
                     const std::function<bool(std::span<const CatalogSchemaInfo>)>& emit) override {
      owner_.EmitSchemas(ctx, version_, schemas_, filter, emit);
    }
    void ListTables(const BindContext& ctx, const CatalogListFilter& filter,
                    const std::function<bool(std::span<const CatalogTableInfo>)>& emit) override {
      owner_.EmitTables(ctx, version_, tables_, filter, emit);
    }
    void ListColumns(const BindContext& ctx, const CatalogListFilter& filter,
                     const std::function<bool(std::span<const CatalogTableColumns>)>& emit) override {
      owner_.EmitColumns(ctx, version_, tables_, filter, emit);
    }

   private:
    EnumerableCatalog& owner_;
    int64_t version_;
    std::vector<std::string> schemas_;
    std::vector<TableDef> tables_;
  };

  void Record(std::string method, const CatalogListFilter& filter, int64_t version) {
    std::lock_guard lock(mutex_);
    calls_.push_back({std::move(method), filter.schema, filter.table, version});
  }

  void EmitSchemas(const BindContext& ctx, int64_t version, const std::vector<std::string>& schemas,
                   const CatalogListFilter& filter,
                   const std::function<bool(std::span<const CatalogSchemaInfo>)>& emit) {
    Record("schemas", filter, version);
    if (on_list) on_list(ctx, "schemas");
    std::vector<CatalogSchemaInfo> matched;
    for (const auto& s : schemas) {
      if (filter.schema && *filter.schema != s) continue;
      matched.push_back({s});
    }
    for (size_t i = 0; i < matched.size(); i += batch_size) {
      ++emitted_batches;
      const size_t n = std::min(batch_size, matched.size() - i);
      if (!emit(std::span<const CatalogSchemaInfo>(matched.data() + i, n))) return;
    }
  }

  void EmitTables(const BindContext& ctx, int64_t version, const std::vector<TableDef>& tables,
                  const CatalogListFilter& filter,
                  const std::function<bool(std::span<const CatalogTableInfo>)>& emit) {
    Record("tables", filter, version);
    if (on_list) on_list(ctx, "tables");
    std::vector<CatalogTableInfo> matched;
    for (const auto& t : tables) {
      if (filter.schema && *filter.schema != t.schema) continue;
      if (filter.table && *filter.table != t.name) continue;
      matched.push_back({t.schema, t.name, t.kind, t.insertable, t.view_definition});
    }
    for (size_t i = 0; i < matched.size(); i += batch_size) {
      ++emitted_batches;
      const size_t n = std::min(batch_size, matched.size() - i);
      if (!emit(std::span<const CatalogTableInfo>(matched.data() + i, n))) break;
    }
    if (after_list_tables) after_list_tables();
  }

  void EmitColumns(const BindContext& ctx, int64_t version, const std::vector<TableDef>& tables,
                   const CatalogListFilter& filter,
                   const std::function<bool(std::span<const CatalogTableColumns>)>& emit) {
    Record("columns", filter, version);
    if (on_list) on_list(ctx, "columns");
    std::vector<CatalogTableColumns> matched;
    for (const auto& t : tables) {
      if (filter.schema && *filter.schema != t.schema) continue;
      if (filter.table && *filter.table != t.name) continue;
      matched.push_back({t.schema, t.name, t.kind, t.insertable, t.table_schema});
    }
    for (size_t i = 0; i < matched.size(); i += batch_size) {
      ++emitted_batches;
      const size_t n = std::min(batch_size, matched.size() - i);
      if (!emit(std::span<const CatalogTableColumns>(matched.data() + i, n))) return;
    }
  }

  std::mutex mutex_;
  int64_t version_ = 1;
  std::vector<std::string> schemas_;
  std::vector<TableDef> tables_;
  std::vector<RecordedFilter> calls_;
};

// An opted-in catalog that fails loudly if touched.
class FailingCatalog final : public Catalog {
 public:
  std::atomic<int> calls = 0;
  bool SupportsListing() const noexcept override { return true; }
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    ++calls;
    throw EngineError(ErrorCode::Internal, "failing catalog must not be contacted");
  }
  void ListSchemas(const BindContext&, const CatalogListFilter&,
                   const std::function<bool(std::span<const CatalogSchemaInfo>)>&) override {
    ++calls;
    throw EngineError(ErrorCode::Internal, "failing catalog must not be contacted");
  }
  void ListTables(const BindContext&, const CatalogListFilter&,
                  const std::function<bool(std::span<const CatalogTableInfo>)>&) override {
    ++calls;
    throw EngineError(ErrorCode::Internal, "failing catalog must not be contacted");
  }
  void ListColumns(const BindContext&, const CatalogListFilter&,
                   const std::function<bool(std::span<const CatalogTableColumns>)>&) override {
    ++calls;
    throw EngineError(ErrorCode::Internal, "failing catalog must not be contacted");
  }
};

// A name-only / offline catalog that does not opt in (SupportsListing() defaults to false).
class OfflineCatalog final : public Catalog {
 public:
  std::atomic<int> calls = 0;
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    ++calls;
    throw EngineError(ErrorCode::Internal, "offline catalog must not be contacted");
  }
  std::optional<Query> ResolveTable(const BindContext&, const TableName&) override {
    ++calls;
    throw EngineError(ErrorCode::Internal, "offline catalog must not be contacted");
  }
};

template <class F>
std::string ExpectError(F run, ErrorCode expected) {
  try {
    run();
  } catch (const EngineError& e) {
    CHECK(e.code() == expected);
    return e.what();
  }
  throw std::runtime_error("expected EngineError");
}

std::vector<std::string> Strings(const Table& table, size_t col) {
  std::vector<std::string> out;
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[col];
    const auto* offsets = reinterpret_cast<const int32_t*>(data.offsets.data());
    const auto* chars = reinterpret_cast<const char*>(data.values.data());
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto index = data.offset + r;
      if (data.validity.size()) {
        CHECK((std::to_integer<unsigned>(data.validity.data()[index / 8]) & (1U << (index % 8))) != 0);
      }
      out.emplace_back(chars + offsets[index], static_cast<size_t>(offsets[index + 1] - offsets[index]));
    }
  }
  return out;
}

std::vector<TableDef> SampleLakeTables() {
  Schema orders{{{"id", Type::Int64, false, {}}, {"total", Type::Decimal128(10, 2), true, {}}}, {}};
  Schema summary{{{"day", Type::Date32, false, {}}, {"revenue", Type::Float64, true, {}}}, {}};
  Schema events{{{"ts", Type::Timestamp(TimeUnit::Micro, ""), false, {}}, {"kind", Type::Utf8, true, {}}}, {}};
  return {
      {"sales", "orders", CatalogObjectKind::Table, true, std::nullopt, orders},
      {"sales", "summary", CatalogObjectKind::View, false, "SELECT day, sum(total) AS revenue FROM orders GROUP BY 1", summary},
      {"archive", "events", CatalogObjectKind::Table, false, std::nullopt, events},
  };
}

void FilterRoutingAndOfflineIsolation() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto lake = std::make_shared<EnumerableCatalog>();
  lake->SetSnapshot(1, {"sales", "archive", "empty_schema"}, SampleLakeTables());
  auto failing = std::make_shared<FailingCatalog>();
  auto offline = std::make_shared<OfflineCatalog>();
  session.RegisterCatalog("lake", lake);
  session.RegisterCatalog("failing", failing);
  session.RegisterCatalog("offline", offline);
  session.Execute("CREATE TABLE local_t AS SELECT 1 AS a");

  // 1. Query only lake.sales: failing & offline untouched, schema filter reaches lake, ResolveTable never called.
  {
    auto tbl = session.Execute(
        "SELECT table_catalog, table_schema, table_name, table_type, is_insertable_into "
        "FROM information_schema.tables "
        "WHERE table_catalog = 'lake' AND table_schema = 'sales' "
        "ORDER BY table_name").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"lake", "lake"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"sales", "sales"}));
    CHECK(Strings(tbl, 2) == (std::vector<std::string>{"orders", "summary"}));
    CHECK(Strings(tbl, 3) == (std::vector<std::string>{"BASE TABLE", "VIEW"}));
    CHECK(Strings(tbl, 4) == (std::vector<std::string>{"YES", "NO"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    CHECK(lake->resolve_calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 1);
    CHECK(calls[0].method == "tables");
    CHECK(calls[0].schema == std::optional<std::string>{"sales"});
    CHECK(!calls[0].table.has_value());
  }

  // 2. information_schema.schemata routed only to lake (includes empty_schema).
  {
    auto tbl = session.Execute(
        "SELECT catalog_name, schema_name FROM information_schema.schemata "
        "WHERE catalog_name = 'lake' ORDER BY schema_name").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"lake", "lake", "lake"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"archive", "empty_schema", "sales"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 1 && calls[0].method == "schemas" && !calls[0].schema.has_value());
  }

  // 3. information_schema.views routed to lake.sales returns view definition and excludes base tables.
  {
    auto tbl = session.Execute(
        "SELECT table_name, view_definition FROM information_schema.views "
        "WHERE table_catalog = 'lake' AND table_schema = 'sales'").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"summary"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"SELECT day, sum(total) AS revenue FROM orders GROUP BY 1"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    (void)lake->TakeCalls();
  }

  // 4. information_schema.columns routes both schema and table filters through.
  {
    auto tbl = session.Execute(
        "SELECT column_name, ordinal_position, is_nullable, data_type, numeric_precision, numeric_scale, is_updatable "
        "FROM information_schema.columns "
        "WHERE table_catalog = 'lake' AND table_schema = 'sales' AND table_name = 'orders' "
        "ORDER BY ordinal_position").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"id", "total"}));
    CHECK(Values(tbl, 1) == (std::vector<Cell>{int64_t{1}, int64_t{2}}));
    CHECK(Strings(tbl, 2) == (std::vector<std::string>{"NO", "YES"}));
    CHECK(Strings(tbl, 3) == (std::vector<std::string>{"int64", "decimal128(10, 2)"}));
    CHECK(Values(tbl, 4) == (std::vector<Cell>{int64_t{64}, int64_t{10}}));
    CHECK(Values(tbl, 5) == (std::vector<Cell>{int64_t{0}, int64_t{2}}));
    CHECK(Strings(tbl, 6) == (std::vector<std::string>{"YES", "YES"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 1);
    CHECK(calls[0].method == "columns");
    CHECK(calls[0].schema == std::optional<std::string>{"sales"});
    CHECK(calls[0].table == std::optional<std::string>{"orders"});
  }

  // 5. Bound parameter routing ($1 = 'lake', $2 = 'sales') and type inference without calling failing.
  {
    const int begins_before = lake->begin_calls.load();
    auto parsed = sql::ParseStatement(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = $1 AND table_schema = $2");
    std::vector<sql::BoundParam> inferred(2);
    sql::InferNullTypes(session, parsed, {true, true}, inferred);
    CHECK(inferred[0].type == Type::Utf8);
    CHECK(inferred[1].type == Type::Utf8);
    CHECK(failing->calls == 0);
    CHECK(lake->begin_calls.load() == begins_before);
    CHECK(lake->TakeCalls().empty());

    // Stopped inference retry on invalid SQL must also never contact external catalogs.
    auto bad_parsed = sql::ParseStatement(
        "SELECT no_such_col FROM information_schema.tables WHERE table_catalog = $1");
    std::vector<sql::BoundParam> bad_inferred(1);
    sql::InferNullTypes(session, bad_parsed, {true}, bad_inferred);
    CHECK(failing->calls == 0);
    CHECK(lake->begin_calls.load() == begins_before);
    CHECK(lake->TakeCalls().empty());

    auto tbl = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_catalog = $1 AND table_schema = $2 ORDER BY table_name",
        {Value::Utf8("lake"), Value::Utf8("sales")}).table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"orders", "summary"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    (void)lake->TakeCalls();
  }

  // 5b. Direct IN-list routing skips failing catalog.
  {
    auto tbl = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_catalog IN ('lake') AND table_schema = 'sales' ORDER BY table_name").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"orders", "summary"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    (void)lake->TakeCalls();
  }

  // 5c. Explicit WHERE filters on both aliases of an INNER JOIN skip failing catalog.
  {
    auto tbl = session.Execute(
        "SELECT t.table_name, c.column_name "
        "FROM information_schema.tables t "
        "JOIN information_schema.columns c "
        "  ON t.table_catalog = c.table_catalog AND t.table_schema = c.table_schema AND t.table_name = c.table_name "
        "WHERE t.table_catalog = 'lake' AND t.table_schema = 'sales' AND t.table_name = 'orders' "
        "  AND c.table_catalog = 'lake' AND c.table_schema = 'sales' AND c.table_name = 'orders' "
        "ORDER BY c.ordinal_position").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"orders", "orders"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"id", "total"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    (void)lake->TakeCalls();
  }

  // 5d. Non-transactional opted-in catalog (BeginStatement returns nullptr) routes to Catalog::List*.
  {
    auto plain = std::make_shared<EnumerableCatalog>();
    plain->use_transactions = false;
    plain->SetSnapshot(1, {"sales"}, SampleLakeTables());
    session.RegisterCatalog("plain", plain);
    auto tbl = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_catalog = 'plain' AND table_schema = 'sales' ORDER BY table_name").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"orders", "summary"}));
    auto show = session.Execute("SHOW TABLES FROM plain.sales").table.value();
    CHECK(Strings(show, 2) == (std::vector<std::string>{"orders", "summary"}));
    CHECK(failing->calls == 0);
    session.UnregisterCatalog("plain");
  }

  // 6. Querying only local 'quixote' catalog touches zero external catalogs.
  {
    lake->begin_calls = 0;
    auto tbl = session.Execute(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'quixote'").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"local_t"}));
    CHECK(lake->begin_calls == 0);
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
  }

  // 7. Unfiltered query after removing failing catalog includes local + lake, never touches offline.
  session.UnregisterCatalog("failing");
  {
    auto tbl = session.Execute(
        "SELECT table_catalog, table_name FROM information_schema.tables ORDER BY table_catalog, table_name").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"lake", "lake", "lake", "quixote"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"events", "orders", "summary", "local_t"}));
    CHECK(offline->calls == 0);
    CHECK(lake->resolve_calls == 0);
    (void)lake->TakeCalls();
  }

  // 8. Persistent view over information_schema.tables never contacts external catalogs (neither at CREATE nor SELECT).
  lake->begin_calls = 0;
  session.Execute("CREATE VIEW v_tables AS SELECT table_catalog, table_name FROM information_schema.tables");
  auto vtbl = session.Execute("SELECT table_catalog, table_name FROM v_tables ORDER BY table_name").table.value();
  CHECK(lake->begin_calls == 0);
  CHECK(Strings(vtbl, 0) == (std::vector<std::string>{"quixote", "quixote"}));
  CHECK(Strings(vtbl, 1) == (std::vector<std::string>{"local_t", "v_tables"}));
}

void StatementSnapshotConsistency() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto lake = std::make_shared<EnumerableCatalog>();
  auto failing = std::make_shared<FailingCatalog>();

  Schema v1_schema{{{"old_col", Type::Int64, false, {}}}, {}};
  Schema v2_schema{{{"new_col", Type::Utf8, true, {}}}, {}};
  lake->SetSnapshot(1, {"sales"}, {{"sales", "orders", CatalogObjectKind::Table, true, std::nullopt, v1_schema}});
  // Mutate the live catalog to version 2 right after ListTables runs!
  lake->after_list_tables = [&] {
    lake->SetSnapshot(2, {"sales"}, {{"sales", "orders", CatalogObjectKind::Table, true, std::nullopt, v2_schema}});
  };
  session.RegisterCatalog("lake", lake);
  session.RegisterCatalog("failing", failing);

  // Join information_schema.tables and information_schema.columns on lake.
  // Explicit WHERE filters on both aliases route only to lake (failing untouched),
  // BeginStatement must be called ONCE, and both sides must describe version 1 (old_col, not new_col)!
  auto tbl = session.Execute(
      "SELECT t.table_name, c.column_name "
      "FROM information_schema.tables t "
      "JOIN information_schema.columns c "
      "  ON t.table_catalog = c.table_catalog "
      " AND t.table_schema = c.table_schema "
      " AND t.table_name = c.table_name "
      "WHERE t.table_catalog = 'lake' AND t.table_schema = 'sales' "
      "  AND c.table_catalog = 'lake' AND c.table_schema = 'sales'").table.value();
  CHECK(Strings(tbl, 0) == (std::vector<std::string>{"orders"}));
  CHECK(Strings(tbl, 1) == (std::vector<std::string>{"old_col"}));
  CHECK(failing->calls == 0);
  CHECK(lake->begin_calls == 1);
  auto calls = lake->TakeCalls();
  CHECK(calls.size() == 2);
  CHECK(calls[0].snapshot_version == 1);
  CHECK(calls[1].snapshot_version == 1);
  CHECK(calls[0].schema == std::optional<std::string>{"sales"});
  CHECK(calls[1].schema == std::optional<std::string>{"sales"});

  // Next statement sees version 2.
  lake->after_list_tables = {};
  auto tbl2 = session.Execute(
      "SELECT column_name FROM information_schema.columns "
      "WHERE table_catalog = 'lake' AND table_schema = 'sales'").table.value();
  CHECK(Strings(tbl2, 0) == (std::vector<std::string>{"new_col"}));
}

void BatchedEarlyStop() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto lake = std::make_shared<EnumerableCatalog>();
  lake->batch_size = 2;
  std::vector<TableDef> many;
  Schema s{{{"id", Type::Int64, false, {}}}, {}};
  for (int i = 0; i < 20; ++i) {
    many.push_back({"sales", "t" + std::to_string(i), CatalogObjectKind::Table, false, std::nullopt, s});
  }
  lake->SetSnapshot(1, {"sales"}, std::move(many));
  session.RegisterCatalog("lake", lake);

  // Simple LIMIT 2 stops after the first batch of 2 rows (out of 10 batches).
  lake->emitted_batches = 0;
  auto tbl = session.Execute(
      "SELECT table_name FROM information_schema.tables "
      "WHERE table_catalog = 'lake' AND table_schema = 'sales' LIMIT 2").table.value();
  CHECK(tbl.num_rows() == 2);
  CHECK(lake->emitted_batches == 1);

  // COUNT(*) with LIMIT 1 must NOT early-stop: must see all 20 tables.
  lake->emitted_batches = 0;
  auto cnt = session.Execute(
      "SELECT count(*) FROM information_schema.tables "
      "WHERE table_catalog = 'lake' AND table_schema = 'sales' LIMIT 1").table.value();
  CHECK(Values(cnt, 0) == (std::vector<Cell>{int64_t{20}}));
  CHECK(lake->emitted_batches == 10);

  // LIMIT 0 (with or without OFFSET) returns 0 rows without calling BeginStatement or ListTables.
  lake->begin_calls = 0;
  lake->emitted_batches = 0;
  auto zero = session.Execute(
      "SELECT table_name FROM information_schema.tables "
      "WHERE table_catalog = 'lake' LIMIT 0").table.value();
  CHECK(zero.num_rows() == 0);
  CHECK(lake->begin_calls == 0);
  CHECK(lake->emitted_batches == 0);

  auto zero_off = session.Execute(
      "SELECT table_name FROM information_schema.tables "
      "WHERE table_catalog = 'lake' LIMIT 0 OFFSET 5").table.value();
  CHECK(zero_off.num_rows() == 0);
  CHECK(lake->begin_calls == 0);
  CHECK(lake->emitted_batches == 0);
}

void ShowTablesScopingAndLocalPreservation() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto lake = std::make_shared<EnumerableCatalog>();
  lake->SetSnapshot(1, {"sales", "archive"}, SampleLakeTables());
  auto failing = std::make_shared<FailingCatalog>();
  auto offline = std::make_shared<OfflineCatalog>();
  session.RegisterCatalog("Lake", lake);  // mixed display casing preserved!
  session.RegisterCatalog("failing", failing);
  session.RegisterCatalog("offline", offline);
  session.Execute("CREATE TABLE local_main AS SELECT 1 AS a");
  session.Execute("CREATE TEMP TABLE local_temp AS SELECT 2 AS b");

  // Unscoped SHOW TABLES and Session::ListTables() stay 100% local with ZERO host calls.
  {
    auto local_entries = session.ListTables();
    CHECK(local_entries.size() == 2);
    auto tbl = session.Execute("SHOW TABLES").table.value();
    CHECK(tbl.num_rows() == 2);
    CHECK(lake->begin_calls == 0);
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
  }

  // SHOW TABLES FROM Lake lists all tables in Lake with preserved display casing.
  {
    auto tbl = session.Execute("SHOW TABLES FROM lake").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"Lake", "Lake", "Lake"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"sales", "sales", "archive"}));
    CHECK(Strings(tbl, 2) == (std::vector<std::string>{"orders", "summary", "events"}));
    CHECK(Strings(tbl, 3) == (std::vector<std::string>{"TABLE", "VIEW", "TABLE"}));
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 1 && calls[0].method == "tables" && !calls[0].schema.has_value());
  }

  // SHOW TABLES IN lake.sales passes schema filter through.
  {
    auto tbl = session.Execute("SHOW TABLES IN lake.sales").table.value();
    CHECK(Strings(tbl, 0) == (std::vector<std::string>{"Lake", "Lake"}));
    CHECK(Strings(tbl, 1) == (std::vector<std::string>{"sales", "sales"}));
    CHECK(Strings(tbl, 2) == (std::vector<std::string>{"orders", "summary"}));
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 1 && calls[0].schema == std::optional<std::string>{"sales"});
  }

  // Local scopes work too: SHOW TABLES FROM main / temp / quixote.main.
  {
    auto main_tbl = session.Execute("SHOW TABLES FROM main").table.value();
    CHECK(Strings(main_tbl, 2) == (std::vector<std::string>{"local_main"}));
    auto temp_tbl = session.Execute("SHOW TABLES IN temp").table.value();
    CHECK(Strings(temp_tbl, 2) == (std::vector<std::string>{"local_temp"}));
    auto qmain_tbl = session.Execute("SHOW TABLES FROM quixote.main").table.value();
    CHECK(Strings(qmain_tbl, 2) == (std::vector<std::string>{"local_main"}));
  }

  // SHOW TABLES FROM offline (not opted in) fails with NotImplemented and makes zero host calls.
  (void)ExpectError([&] { (void)session.Execute("SHOW TABLES FROM offline"); }, ErrorCode::NotImplemented);
  CHECK(offline->calls == 0);

  // Unknown catalog fails cleanly with Invalid.
  (void)ExpectError([&] { (void)session.Execute("SHOW TABLES FROM no_such_catalog"); }, ErrorCode::Invalid);
  (void)ExpectError([&] { (void)session.Execute("SHOW TABLES FROM no_such_catalog.sales"); }, ErrorCode::Invalid);
}

void CancelPendingListing() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto slow = std::make_shared<EnumerableCatalog>();
  slow->SetSnapshot(1, {"sales"}, SampleLakeTables());
  session.RegisterCatalog("slow", slow);

  auto run_cancelled = [&](const std::function<void()>& action) {
    std::latch entered(1);
    std::mutex mu;
    std::condition_variable cv;
    bool cancelled = false;
    slow->on_list = [&](const BindContext& ctx, const std::string&) {
      const auto reg = ctx.cancel().OnCancel([&] {
        {
          std::lock_guard lock(mu);
          cancelled = true;
        }
        cv.notify_all();
      });
      entered.count_down();
      std::unique_lock lock(mu);
      cv.wait(lock, [&] { return cancelled; });
    };
    std::thread canceller([&] {
      entered.wait();
      session.Cancel();
    });
    (void)ExpectError(action, ErrorCode::Cancelled);
    canceller.join();
    slow->on_list = {};
  };

  run_cancelled([&] {
    (void)session.Execute("SELECT * FROM information_schema.tables WHERE table_catalog = 'slow'");
  });
  run_cancelled([&] {
    (void)session.Execute("SHOW TABLES FROM slow");
  });
#ifdef QUIXOTE_TEST_ADBC
  run_cancelled([&] {
    adbc::ObjectFilter filter;
    filter.depth = ADBC_OBJECT_DEPTH_TABLES;
    filter.catalog = "slow";
    ArrowArrayStream stream{};
    adbc::GetObjects(session, filter, &stream);
    if (stream.release) stream.release(&stream);
  });
#endif
}

void RejectInvalidUtf8AndCycles() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto bad = std::make_shared<EnumerableCatalog>();
  Schema ok_schema{{{"id", Type::Int64, false, {}}}, {}};
  bad->SetSnapshot(1, {"\xFF\xFE"}, {{"sales", "\xFF", CatalogObjectKind::Table, false, std::nullopt, ok_schema}});
  session.RegisterCatalog("bad", bad);

  (void)ExpectError([&] {
    (void)session.Execute("SELECT * FROM information_schema.schemata WHERE catalog_name = 'bad'");
  }, ErrorCode::Invalid);
  (void)ExpectError([&] {
    (void)session.Execute("SELECT * FROM information_schema.tables WHERE table_catalog = 'bad'");
  }, ErrorCode::Invalid);
  (void)ExpectError([&] {
    (void)session.Execute("SHOW TABLES FROM bad");
  }, ErrorCode::Invalid);

  // Cyclic listing: a catalog whose ListTables queries information_schema.tables for itself.
  auto cyclic = std::make_shared<EnumerableCatalog>();
  cyclic->SetSnapshot(1, {"sales"}, SampleLakeTables());
  cyclic->on_list = [](const BindContext& ctx, const std::string&) {
    (void)ctx.session().Sql("SELECT * FROM information_schema.tables WHERE table_catalog = 'cyclic'").Collect();
  };
  session.RegisterCatalog("cyclic", cyclic);
  const auto msg = ExpectError([&] {
    (void)session.Execute("SELECT * FROM information_schema.tables WHERE table_catalog = 'cyclic'");
  }, ErrorCode::Invalid);
  CHECK(msg.find("cyclic catalog listing") != std::string::npos);
}

void UnicodeCaseAndJoinRoutingEdgeCases() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto ecole = std::make_shared<EnumerableCatalog>();
  Schema one_col{{{"c1", Type::Int64, false, {}}}, {}};
  Schema two_cols{{{"c1", Type::Int64, false, {}}, {"c2", Type::Int64, false, {}}}, {}};
  ecole->SetSnapshot(
      1, {"Sales", "sales"},
      {
          {"Sales", "A", CatalogObjectKind::Table, false, std::nullopt, one_col},
          {"sales", "B", CatalogObjectKind::Table, false, std::nullopt, two_cols},
      });
  auto failing = std::make_shared<FailingCatalog>();
  session.RegisterCatalog("École", ecole);
  session.RegisterCatalog("Ä", ecole);
  session.RegisterCatalog("failing", failing);

  // 1. Direct WHERE equality and IN routing find 'École' and 'Ä' without calling failing.
  {
    auto t1 = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_catalog = 'École' ORDER BY table_name").table.value();
    CHECK(Strings(t1, 0) == (std::vector<std::string>{"A", "B"}));
    auto t2 = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_catalog IN ('École', 'Ä') ORDER BY table_catalog, table_name").table.value();
    CHECK(Strings(t2, 0) == (std::vector<std::string>{"A", "B", "A", "B"}));
    auto sch = session.Execute(
        "SELECT schema_name FROM information_schema.schemata "
        "WHERE catalog_name = 'École' ORDER BY schema_name").table.value();
    CHECK(Strings(sch, 0) == (std::vector<std::string>{"Sales", "sales"}));
    CHECK(failing->calls == 0);
  }

  // 2. Non-direct conditions (such as lower(), ON-only, or USING) list all opted-in catalogs,
  // so a failing catalog surfaces its error as documented.
  {
    (void)ExpectError([&] {
      (void)session.Execute(
          "SELECT table_name FROM information_schema.tables WHERE lower(table_catalog) = 'école'");
    }, ErrorCode::Internal);
    CHECK(failing->calls > 0);
    failing->calls = 0;

    (void)ExpectError([&] {
      (void)session.Execute(
          "SELECT t.table_name FROM information_schema.tables t "
          "JOIN information_schema.columns c "
          "  ON t.table_catalog = c.table_catalog AND t.table_name = c.table_name "
          "WHERE t.table_catalog = 'École'");
    }, ErrorCode::Internal);
    CHECK(failing->calls > 0);
    failing->calls = 0;
  }

  // 3. Direct qualified WHERE on eligible join aliases, EXISTS, and NULL equalities skip failing.
  {
    auto both = session.Execute(
        "SELECT t.table_name, c.column_name FROM information_schema.tables t "
        "JOIN information_schema.columns c "
        "  ON t.table_catalog = c.table_catalog AND t.table_name = c.table_name "
        "WHERE t.table_catalog = 'École' AND c.table_catalog = 'École' "
        "ORDER BY t.table_name, c.column_name").table.value();
    CHECK(Strings(both, 0) == (std::vector<std::string>{"A", "B", "B"}));
    CHECK(Strings(both, 1) == (std::vector<std::string>{"c1", "c1", "c2"}));

    auto ex1 = session.Execute(
        "SELECT 1 AS hit WHERE EXISTS ("
        "  SELECT 1 FROM information_schema.tables WHERE table_catalog = 'École' AND table_name = 'A'"
        ")").table.value();
    CHECK(ex1.num_rows() == 1);
    auto ex2 = session.Execute(
        "SELECT v.name FROM (VALUES ('A'), ('Z')) AS v(name) WHERE EXISTS ("
        "  SELECT 1 FROM information_schema.tables t "
        "  WHERE t.table_catalog = 'École' AND t.table_name = v.name"
        ")").table.value();
    CHECK(Strings(ex2, 0) == (std::vector<std::string>{"A"}));

    auto n1 = session.Execute(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = NULL").table.value();
    CHECK(n1.num_rows() == 0);
    auto n2 = session.Execute(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = $1",
        {Value::Null(Type::Utf8)}).table.value();
    CHECK(n2.num_rows() == 0);
    auto n3 = session.Execute(
        "SELECT l.table_name FROM information_schema.tables l "
        "LEFT JOIN (VALUES ('x')) AS r(v) ON false "
        "WHERE l.table_catalog = 'École' ORDER BY l.table_name").table.value();
    CHECK(Strings(n3, 0) == (std::vector<std::string>{"A", "B"}));

    session.Execute("CREATE TABLE tag_map(name VARCHAR, tag VARCHAR)");
    session.Execute("INSERT INTO tag_map VALUES ('A', 'alpha'), ('B', 'beta')");
    auto joined = session.Execute(
        "SELECT t.table_name, tag_map.tag FROM information_schema.tables t "
        "JOIN tag_map ON t.table_name = tag_map.name "
        "WHERE t.table_catalog = 'École' ORDER BY t.table_name").table.value();
    CHECK(Strings(joined, 0) == (std::vector<std::string>{"A", "B"}));
    CHECK(Strings(joined, 1) == (std::vector<std::string>{"alpha", "beta"}));

    auto semi = session.Execute(
        "SELECT t.table_name FROM information_schema.tables t "
        "LEFT SEMI JOIN tag_map ON t.table_name = tag_map.name "
        "WHERE t.table_catalog = 'École' ORDER BY t.table_name").table.value();
    CHECK(Strings(semi, 0) == (std::vector<std::string>{"A", "B"}));

    auto anti = session.Execute(
        "SELECT t.table_name FROM information_schema.tables t "
        "LEFT ANTI JOIN (VALUES ('B')) AS skip(name) ON t.table_name = skip.name "
        "WHERE t.table_catalog = 'École'").table.value();
    CHECK(Strings(anti, 0) == (std::vector<std::string>{"A"}));

    CHECK(failing->calls == 0);

    session.Execute("CREATE TEMP TABLE ins_target AS SELECT * FROM information_schema.tables WHERE table_catalog = NULL");
    const int ecole_before = ecole->begin_calls.load();
    auto ins_ast = sql::ParseStatement(
        "INSERT INTO ins_target SELECT * FROM information_schema.tables WHERE table_catalog = $1");
    auto inferred = sql::PlanForTypes(session, ins_ast, {}, {});
    CHECK(inferred.size() == 1 && inferred[0].has_value() && *inferred[0] == Type::Utf8);
    sql::ValidateStatement(session, ins_ast);
    CHECK(ecole->begin_calls == ecole_before);
    CHECK(failing->calls == 0);
  }

  // 4. Without failing registered, ambiguity errors, Unicode lower(), ASOF, nested USING,
  // and NATURAL joins return exact results.
  session.UnregisterCatalog("failing");
  {
    session.Execute("CREATE TABLE dup_cat(table_catalog VARCHAR)");
    session.Execute("INSERT INTO dup_cat VALUES ('École')");
    const auto ambig = ExpectError([&] {
      (void)session.Execute(
          "SELECT table_name FROM information_schema.tables "
          "JOIN dup_cat ON true WHERE table_catalog = 'École'");
    }, ErrorCode::Invalid);
    CHECK(ambig.find("ambiguous") != std::string::npos);

    auto t1 = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE lower(table_catalog) = 'école' ORDER BY table_name").table.value();
    CHECK(Strings(t1, 0) == (std::vector<std::string>{"A", "B"}));
    auto t1_umlaut = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE lower(table_catalog) = 'ä' ORDER BY table_name").table.value();
    CHECK(Strings(t1_umlaut, 0) == (std::vector<std::string>{"A", "B"}));
    auto t2 = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE lower(table_catalog) IN ('école', 'ä') ORDER BY table_catalog, table_name").table.value();
    CHECK(Strings(t2, 0) == (std::vector<std::string>{"A", "B", "A", "B"}));
    auto t3 = session.Execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE lower(table_catalog) = 'ÉCOLE'").table.value();
    CHECK(t3.num_rows() == 0);

    // ASOF JOIN right side must never be pruned by WHERE or a later JOIN ON.
    auto asof1 = session.Execute(
        "SELECT c.table_name, c.ordinal_position "
        "FROM (VALUES ('École', 2)) AS l(cat, ord) "
        "ASOF JOIN information_schema.columns c "
        "  ON l.cat = c.table_catalog AND l.ord >= c.ordinal_position "
        "WHERE c.table_name = 'A'").table.value();
    CHECK(asof1.num_rows() == 0);

    auto asof2 = session.Execute(
        "SELECT c.table_name, c.ordinal_position "
        "FROM ((VALUES ('École', 2)) AS l(cat, ord) "
        "  ASOF JOIN information_schema.columns c "
        "    ON l.cat = c.table_catalog AND l.ord >= c.ordinal_position) "
        "JOIN (VALUES ('A')) AS d(name) ON c.table_name = d.name AND c.table_name = 'A'").table.value();
    CHECK(asof2.num_rows() == 0);

    // Nested LEFT JOIN USING mixing a local relation and information_schema preserves local rows.
    auto nested_using = session.Execute(
        "SELECT table_catalog, t.table_name, c.column_name "
        "FROM ((VALUES ('local_only', 's', 't')) AS v(table_catalog, table_schema, table_name) "
        "  LEFT JOIN information_schema.tables t USING (table_catalog)) "
        "LEFT JOIN information_schema.columns c USING (table_catalog) "
        "WHERE table_catalog = 'local_only'").table.value();
    CHECK(nested_using.num_rows() == 1);
    CHECK(Strings(nested_using, 0) == (std::vector<std::string>{"local_only"}));

    auto u1 = session.Execute(
        "SELECT table_name, column_name FROM information_schema.tables "
        "JOIN information_schema.columns USING (table_catalog, table_schema, table_name) "
        "WHERE table_catalog = 'École' ORDER BY table_name, column_name").table.value();
    CHECK(Strings(u1, 0) == (std::vector<std::string>{"A", "B", "B"}));
    auto u2 = session.Execute(
        "SELECT table_name, column_name FROM information_schema.tables "
        "NATURAL JOIN information_schema.columns "
        "WHERE table_catalog = 'École' ORDER BY table_name, column_name").table.value();
    CHECK(Strings(u2, 0) == (std::vector<std::string>{"A", "B", "B"}));
  }
}

void NestedListingStackLimit() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);

  // Register each hop on demand and unregister the previous hop so nested listing
  // reaches the stack guard without scanning a thousand idle catalogs at every frame.
  struct ChainCatalog : Catalog {
    Session* session = nullptr;
    int index = 0;
    bool SupportsListing() const noexcept override { return true; }
    std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return std::nullopt; }
    void ListTables(const BindContext& ctx, const CatalogListFilter&,
                    const std::function<bool(std::span<const CatalogTableInfo>)>&) override {
      auto next = std::make_shared<ChainCatalog>();
      next->session = session;
      next->index = index + 1;
      const std::string next_name = "chain_" + std::to_string(next->index);
      session->UnregisterCatalog("chain_" + std::to_string(index));
      session->RegisterCatalog(next_name, std::move(next));
      (void)ctx.session().Sql("SHOW TABLES FROM " + next_name).Collect();
    }
  };
  {
    auto cat = std::make_shared<ChainCatalog>();
    cat->session = &session;
    cat->index = 0;
    session.RegisterCatalog("chain_0", std::move(cat));
  }
  OnSmallStack([&] {
    const auto msg = ExpectError([&] {
      (void)session.Execute("SHOW TABLES FROM chain_0");
    }, ErrorCode::Invalid);
    CHECK(msg.find("stack") != std::string::npos);
  });

#ifdef QUIXOTE_TEST_ADBC
  struct AdbcChainCatalog : Catalog {
    Session* session = nullptr;
    int index = 0;
    bool SupportsListing() const noexcept override { return true; }
    std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return std::nullopt; }
    void ListSchemas(const BindContext&, const CatalogListFilter&,
                     const std::function<bool(std::span<const CatalogSchemaInfo>)>&) override {
      auto next = std::make_shared<AdbcChainCatalog>();
      next->session = session;
      next->index = index + 1;
      const std::string next_name = "adbc_chain_" + std::to_string(next->index);
      session->UnregisterCatalog("adbc_chain_" + std::to_string(index));
      session->RegisterCatalog(next_name, std::move(next));
      adbc::ObjectFilter f;
      f.depth = ADBC_OBJECT_DEPTH_DB_SCHEMAS;
      f.catalog = next_name;
      ArrowArrayStream stream{};
      adbc::GetObjects(*session, f, &stream);
      if (stream.release) stream.release(&stream);
    }
  };
  Session adbc_session(rt, 16 << 20);
  {
    auto cat = std::make_shared<AdbcChainCatalog>();
    cat->session = &adbc_session;
    cat->index = 0;
    adbc_session.RegisterCatalog("adbc_chain_0", std::move(cat));
  }
  OnSmallStack([&] {
    const auto msg = ExpectError([&] {
      adbc::ObjectFilter f;
      f.depth = ADBC_OBJECT_DEPTH_DB_SCHEMAS;
      f.catalog = "adbc_chain_0";
      ArrowArrayStream stream{};
      adbc::GetObjects(adbc_session, f, &stream);
      if (stream.release) stream.release(&stream);
    }, ErrorCode::Invalid);
    CHECK(msg.find("stack") != std::string::npos);
  });
#endif
}

void NestedRetainedCatalogReplacement() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);

  // Case A: Transactional listing catalog replaced by a non-listing catalog during ResolveTable.
  // Nested information_schema.tables and SHOW TABLES must still see the retained transactional catalog.
  auto retained = std::make_shared<EnumerableCatalog>();
  retained->allow_resolve = true;
  retained->SetSnapshot(1, {"sales"}, SampleLakeTables());
  auto replacement = std::make_shared<OfflineCatalog>();
  struct TriggerCatalog : Catalog {
    Session* session = nullptr;
    std::shared_ptr<Catalog> replacement;
    std::vector<std::string> nested_info_tables;
    std::vector<std::string> nested_show_tables;
    std::optional<Query> ResolveTable(const BindContext& ctx, const TableName&) override {
      session->RegisterCatalog("lake", replacement);
      auto t1 = ctx.session().Sql(
          "SELECT table_name FROM information_schema.tables "
          "WHERE table_catalog = 'lake' AND table_schema = 'sales' ORDER BY table_name").Collect();
      nested_info_tables = Strings(t1, 0);
      auto t2 = ctx.session().Sql("SHOW TABLES FROM lake.sales").Collect();
      nested_show_tables = Strings(t2, 2);
      return ctx.session().Sql("SELECT 1 AS x");
    }
  };
  auto trigger = std::make_shared<TriggerCatalog>();
  trigger->session = &session;
  trigger->replacement = replacement;
  session.RegisterCatalog("lake", retained);
  session.RegisterCatalog("trig", trigger);

  // Reference lake.sales.orders first so the statement retains `retained`'s transaction,
  // then resolve trig.main.go which replaces `lake` with a non-listing OfflineCatalog.
  auto q = session.Execute("SELECT count(*) FROM lake.sales.orders, trig.main.go").table.value();
  CHECK(q.num_rows() == 1);
  CHECK(trigger->nested_info_tables == (std::vector<std::string>{"orders", "summary"}));
  CHECK(trigger->nested_show_tables == (std::vector<std::string>{"orders", "summary"}));
  CHECK(replacement->calls == 0);

  // Case B: Non-listing transactional catalog replaced by a listing catalog during ResolveTable.
  // Nested information_schema.tables must NOT call listing on the retained non-listing transaction.
  struct NonListingTxCatalog : Catalog {
    struct Tx : CatalogTransaction {
      std::optional<Query> ResolveTable(const BindContext& ctx, const TableName&) override {
        return ctx.session().Sql("SELECT 1 AS x");
      }
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
      return std::make_shared<Tx>();
    }
    std::optional<Query> ResolveTable(const BindContext& ctx, const TableName&) override {
      return ctx.session().Sql("SELECT 1 AS x");
    }
  };
  auto non_listing = std::make_shared<NonListingTxCatalog>();
  auto new_listing = std::make_shared<EnumerableCatalog>();
  new_listing->SetSnapshot(1, {"sales"}, SampleLakeTables());
  struct TriggerB : Catalog {
    Session* session = nullptr;
    std::shared_ptr<Catalog> replacement;
    int64_t nested_rows = -1;
    std::optional<Query> ResolveTable(const BindContext& ctx, const TableName&) override {
      session->RegisterCatalog("nl", replacement);
      auto t = ctx.session().Sql(
          "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'nl'").Collect();
      nested_rows = t.num_rows();
      return ctx.session().Sql("SELECT 1 AS x");
    }
  };
  auto trig_b = std::make_shared<TriggerB>();
  trig_b->session = &session;
  trig_b->replacement = new_listing;
  session.RegisterCatalog("nl", non_listing);
  session.RegisterCatalog("trig_b", trig_b);
  (void)session.Execute("SELECT count(*) FROM nl.main.t, trig_b.main.go");
  CHECK(trig_b->nested_rows == 0);
  CHECK(new_listing->begin_calls == 0);
}

#ifdef QUIXOTE_TEST_ADBC
struct AdbcCol {
  std::string name;
  int32_t ordinal;
  std::string type;
};
struct AdbcTable {
  std::string name;
  std::string type;
  bool has_columns = false;
  std::vector<AdbcCol> columns;
};
struct AdbcSchema {
  std::string name;
  bool has_tables = false;
  std::vector<AdbcTable> tables;
};
struct AdbcCatalog {
  std::string name;
  bool has_schemas = false;
  std::vector<AdbcSchema> schemas;
};

std::string ReadStr(const ArrowArrayView* view, int64_t idx) {
  ArrowStringView sv = ArrowArrayViewGetStringUnsafe(view, idx);
  return std::string(sv.data, static_cast<size_t>(sv.size_bytes));
}

std::vector<AdbcCatalog> RunGetObjects(const Session& session, const adbc::ObjectFilter& filter) {
  ArrowArrayStream stream{};
  adbc::GetObjects(session, filter, &stream);
  struct StreamOwner {
    ArrowArrayStream* s;
    ~StreamOwner() { if (s->release) s->release(s); }
  } owner{&stream};

  ArrowSchema schema{};
  CHECK(stream.get_schema(&stream, &schema) == 0);
  struct SchemaOwner {
    ArrowSchema* s;
    ~SchemaOwner() { if (s->release) s->release(s); }
  } s_owner{&schema};

  ArrowArray batch{};
  CHECK(stream.get_next(&stream, &batch) == 0);
  struct BatchOwner {
    ArrowArray* b;
    ~BatchOwner() { if (b->release) b->release(b); }
  } b_owner{&batch};

  ArrowArrayView view{};
  ArrowError err{};
  CHECK(ArrowArrayViewInitFromSchema(&view, &schema, &err) == NANOARROW_OK);
  struct ViewOwner {
    ArrowArrayView* v;
    ~ViewOwner() { ArrowArrayViewReset(v); }
  } v_owner{&view};
  CHECK(ArrowArrayViewSetArray(&view, &batch, &err) == NANOARROW_OK);

  std::vector<AdbcCatalog> out;
  for (int64_t ci = 0; ci < batch.length; ++ci) {
    AdbcCatalog cat;
    cat.name = ReadStr(view.children[0], ci);
    auto* schemas_list = view.children[1];
    if (!ArrowArrayViewIsNull(schemas_list, ci)) {
      cat.has_schemas = true;
      const int64_t s_start = ArrowArrayViewListChildOffset(schemas_list, ci);
      const int64_t s_end = ArrowArrayViewListChildOffset(schemas_list, ci + 1);
      auto* schema_item = schemas_list->children[0];
      for (int64_t si = s_start; si < s_end; ++si) {
        AdbcSchema sc;
        sc.name = ReadStr(schema_item->children[0], si);
        auto* tables_list = schema_item->children[1];
        if (!ArrowArrayViewIsNull(tables_list, si)) {
          sc.has_tables = true;
          const int64_t t_start = ArrowArrayViewListChildOffset(tables_list, si);
          const int64_t t_end = ArrowArrayViewListChildOffset(tables_list, si + 1);
          auto* table_item = tables_list->children[0];
          for (int64_t ti = t_start; ti < t_end; ++ti) {
            AdbcTable tb;
            tb.name = ReadStr(table_item->children[0], ti);
            tb.type = ReadStr(table_item->children[1], ti);
            auto* cols_list = table_item->children[2];
            if (!ArrowArrayViewIsNull(cols_list, ti)) {
              tb.has_columns = true;
              const int64_t k_start = ArrowArrayViewListChildOffset(cols_list, ti);
              const int64_t k_end = ArrowArrayViewListChildOffset(cols_list, ti + 1);
              auto* col_item = cols_list->children[0];
              for (int64_t ki = k_start; ki < k_end; ++ki) {
                tb.columns.push_back({
                    ReadStr(col_item->children[0], ki),
                    static_cast<int32_t>(ArrowArrayViewGetIntUnsafe(col_item->children[1], ki)),
                    ReadStr(col_item->children[4], ki),
                });
              }
            }
            sc.tables.push_back(std::move(tb));
          }
        }
        cat.schemas.push_back(std::move(sc));
      }
    }
    out.push_back(std::move(cat));
  }
  return out;
}

void AdbcGetObjectsDiscovery() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto lake = std::make_shared<EnumerableCatalog>();
  lake->SetSnapshot(1, {"sales", "archive", "empty_schema"}, SampleLakeTables());
  auto failing = std::make_shared<FailingCatalog>();
  auto offline = std::make_shared<OfflineCatalog>();
  session.RegisterCatalog("lake", lake);
  session.RegisterCatalog("failing", failing);
  session.RegisterCatalog("offline", offline);
  session.Execute("CREATE TABLE local_t AS SELECT 1 AS a");

  // 1. DEPTH_CATALOGS: includes failing, lake, quixote (never offline), makes ZERO host calls!
  {
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_CATALOGS;
    auto cats = RunGetObjects(session, f);
    CHECK(cats.size() == 3);
    CHECK(cats[0].name == "failing" && !cats[0].has_schemas);
    CHECK(cats[1].name == "lake" && !cats[1].has_schemas);
    CHECK(cats[2].name == "quixote" && !cats[2].has_schemas);
    CHECK(lake->begin_calls == 0);
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
  }

  // 2. DEPTH_DB_SCHEMAS filtered to lake: failing/offline untouched, returns empty_schema too.
  {
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_DB_SCHEMAS;
    f.catalog = "lake";
    auto cats = RunGetObjects(session, f);
    CHECK(cats.size() == 1 && cats[0].name == "lake" && cats[0].has_schemas);
    CHECK(cats[0].schemas.size() == 3);
    CHECK(cats[0].schemas[0].name == "archive" && !cats[0].schemas[0].has_tables);
    CHECK(cats[0].schemas[1].name == "empty_schema" && !cats[0].schemas[1].has_tables);
    CHECK(cats[0].schemas[2].name == "sales" && !cats[0].schemas[2].has_tables);
    CHECK(failing->calls == 0);
    CHECK(offline->calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 1 && calls[0].method == "schemas");
  }

  // 3. DEPTH_TABLES filtered to lake.sales + table_types={"view"}: never calls ListColumns or ResolveTable.
  {
    lake->begin_calls = 0;
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_TABLES;
    f.catalog = "lake";
    f.db_schema = "sales";
    f.table_types = std::vector<std::string>{"view"};
    auto cats = RunGetObjects(session, f);
    CHECK(cats.size() == 1 && cats[0].schemas.size() == 1 && cats[0].schemas[0].name == "sales");
    CHECK(cats[0].schemas[0].tables.size() == 1);
    CHECK(cats[0].schemas[0].tables[0].name == "summary");
    CHECK(cats[0].schemas[0].tables[0].type == "view");
    CHECK(!cats[0].schemas[0].tables[0].has_columns);
    CHECK(lake->begin_calls == 1);
    CHECK(lake->resolve_calls == 0);
    CHECK(failing->calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 2);
    CHECK(calls[0].method == "schemas" && calls[0].schema == std::optional<std::string>{"sales"});
    CHECK(calls[1].method == "tables" && calls[1].schema == std::optional<std::string>{"sales"});
  }

  // 4. DEPTH_ALL filtered to lake.sales.orders with column_name pattern "tot%": calls ListSchemas + ListColumns once.
  {
    lake->begin_calls = 0;
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_ALL;
    f.catalog = "lake";
    f.db_schema = "sales";
    f.table_name = "orders";
    f.column_name = "tot%";
    auto cats = RunGetObjects(session, f);
    CHECK(cats.size() == 1 && cats[0].schemas.size() == 1 && cats[0].schemas[0].tables.size() == 1);
    const auto& tb = cats[0].schemas[0].tables[0];
    CHECK(tb.name == "orders" && tb.type == "table" && tb.has_columns);
    CHECK(tb.columns.size() == 1);
    CHECK(tb.columns[0].name == "total");
    CHECK(tb.columns[0].ordinal == 2);
    CHECK(tb.columns[0].type == "decimal128(10, 2)");
    CHECK(lake->begin_calls == 1);
    CHECK(lake->resolve_calls == 0);
    CHECK(failing->calls == 0);
    auto calls = lake->TakeCalls();
    CHECK(calls.size() == 2);
    CHECK(calls[0].method == "schemas" && calls[0].schema == std::optional<std::string>{"sales"});
    CHECK(calls[1].method == "columns" && calls[1].schema == std::optional<std::string>{"sales"} &&
          calls[1].table == std::optional<std::string>{"orders"});
  }

  // 5. Catalog aliases share one BeginStatement snapshot in GetObjects and return consistent metadata.
  {
    auto shared = std::make_shared<EnumerableCatalog>();
    shared->SetSnapshot(1, {"sales"}, SampleLakeTables());
    bool mutated = false;
    shared->on_list = [&](const BindContext&, const std::string& method) {
      if (!mutated && method == "schemas") {
        mutated = true;
        shared->SetSnapshot(2, {"mutated"}, {});
      }
    };
    Session alias_session(rt, 16 << 20);
    alias_session.RegisterCatalog("alias_a", shared);
    alias_session.RegisterCatalog("alias_b", shared);
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_TABLES;
    f.catalog = "alias_%";
    auto cats = RunGetObjects(alias_session, f);
    CHECK(cats.size() == 2);
    CHECK(cats[0].name == "alias_a" && cats[0].schemas.size() == 2 &&
          cats[0].schemas[0].name == "archive" && cats[0].schemas[1].name == "sales");
    CHECK(cats[1].name == "alias_b" && cats[1].schemas.size() == 2 &&
          cats[1].schemas[0].name == "archive" && cats[1].schemas[1].name == "sales");
    CHECK(shared->begin_calls == 1);
  }

  // 6. Cancelled GetObjects leaves output ArrowArrayStream untouched (release == nullptr).
  {
    ArrowArrayStream out{};
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_ALL;
    f.catalog = "lake";
    bool cancelled = false;
    (void)ExpectError([&] {
      adbc::GetObjects(session, f, &out, [&] {
        // Trigger cancellation during listing/serialization.
        if (!cancelled) {
          cancelled = true;
          return false;
        }
        return true;
      });
    }, ErrorCode::Cancelled);
    CHECK(out.release == nullptr);
  }
}
#endif

// Replacing or unregistering an untouched offline catalog inside a nested callback must never
// call BeginStatement() on the offline catalog in information_schema, SHOW TABLES, or ADBC GetObjects.
void UntouchedOfflineReplacementNeverContactsOffline() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);
  auto trigger = std::make_shared<EnumerableCatalog>();
  trigger->SetSnapshot(1, {"sales"}, SampleLakeTables());
  auto offline = std::make_shared<OfflineCatalog>();
  auto replacement = std::make_shared<EnumerableCatalog>();
  replacement->SetSnapshot(1, {"sales"}, SampleLakeTables());
  session.RegisterCatalog("trigger", trigger);
  session.RegisterCatalog("off", offline);

  bool ran = false;
  trigger->on_list = [&](const BindContext&, const std::string&) {
    if (ran) return;
    ran = true;
    session.RegisterCatalog("off", replacement);
    auto tbl = session.Execute(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'off' ORDER BY table_name").table.value();
    CHECK(tbl.num_rows() == 3);
    auto show = session.Execute("SHOW TABLES FROM off").table.value();
    CHECK(show.num_rows() == 3);
#ifdef QUIXOTE_TEST_ADBC
    adbc::ObjectFilter f;
    f.depth = ADBC_OBJECT_DEPTH_TABLES;
    f.catalog = "off";
    auto cats = RunGetObjects(session, f);
    CHECK(cats.size() == 1 && cats[0].name == "off");
#endif
    session.UnregisterCatalog("off");
    auto gone = session.Execute(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'off'").table.value();
    CHECK(gone.num_rows() == 0);
  };
  auto outer = session.Execute(
      "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'trigger'").table.value();
  CHECK(ran && outer.num_rows() == 3);
  CHECK(offline->calls == 0);
}

std::vector<std::string> SerializeRows(const Table& table) {
  std::vector<std::string> rows;
  const auto& fields = table.schema().fields;
  for (const auto& batch : table.batches()) {
    const auto& cols = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      std::string line;
      for (size_t c = 0; c < fields.size(); ++c) {
        if (c > 0) line.push_back('\x1f');
        const auto& data = cols[c];
        const uint64_t idx = data.offset + r;
        const bool is_null = data.validity.size() != 0 &&
                             ((std::to_integer<unsigned>(data.validity.data()[idx / 8]) & (1U << (idx % 8))) == 0);
        if (is_null) {
          line += "\x01NULL\x01";
        } else if (fields[c].type == Type::Utf8) {
          const auto* offsets = reinterpret_cast<const int32_t*>(data.offsets.data());
          const auto* chars = reinterpret_cast<const char*>(data.values.data());
          line.push_back('\x02');
          line.append(chars + offsets[idx], static_cast<size_t>(offsets[idx + 1] - offsets[idx]));
          line.push_back('\x02');
        } else if (fields[c].type == Type::Int64) {
          const auto* vals = reinterpret_cast<const int64_t*>(data.values.data());
          line += std::to_string(vals[idx]);
        } else if (fields[c].type == Type::Int32) {
          const auto* vals = reinterpret_cast<const int32_t*>(data.values.data());
          line += std::to_string(vals[idx]);
        } else {
          throw std::runtime_error("unexpected column type in differential test");
        }
      }
      rows.push_back(std::move(line));
    }
  }
  return rows;
}

// Randomized differential test: compare information_schema queries against materialized copies
// created via CREATE TABLE ... AS across all join types, nested joins, ON/WHERE predicates
// (=, IN, lower(), IS NULL, OR, qualified/unqualified columns, parameters, LIMIT).
void RandomizedInfoSchemaJoinDifferential() {
  auto rt = MakeTestRuntime({2, 2, 64 << 20});
  Session session(rt, 16 << 20);

  Schema one_col{{{"c1", Type::Int64, false, {}}}, {}};
  Schema two_cols{{{"c1", Type::Int64, false, {}}, {"c2", Type::Utf8, true, {}}}, {}};
  Schema three_cols{{{"c1", Type::Int64, false, {}}, {"c2", Type::Utf8, true, {}}, {"c3", Type::Int64, true, {}}}, {}};

  auto alpha = std::make_shared<EnumerableCatalog>();
  alpha->SetSnapshot(
      1, {"Sales", "sales", "Ärchiv"},
      {
          {"Sales", "Orders", CatalogObjectKind::Table, true, std::nullopt, one_col},
          {"Sales", "Common", CatalogObjectKind::Table, false, std::nullopt, two_cols},
          {"sales", "Common", CatalogObjectKind::View, false, "SELECT 1", three_cols},
          {"Ärchiv", "Übersicht", CatalogObjectKind::Table, false, std::nullopt, two_cols},
      });
  auto umlaut = std::make_shared<EnumerableCatalog>();
  umlaut->SetSnapshot(
      1, {"Sales", "Ärchiv"},
      {
          {"Sales", "Common", CatalogObjectKind::Table, false, std::nullopt, one_col},
          {"Ärchiv", "Orders", CatalogObjectKind::Table, true, std::nullopt, three_cols},
      });
  session.RegisterCatalog("Alpha", alpha);
  session.RegisterCatalog("Älpha", umlaut);
  session.Execute("CREATE TABLE local_t AS SELECT 1 AS a, 2 AS b");
  session.Execute("CREATE TABLE local_meta(table_catalog VARCHAR, table_schema VARCHAR, table_name VARCHAR)");
  session.Execute(
      "INSERT INTO local_meta VALUES "
      "('Alpha', 'Sales', 'Orders'), ('Älpha', 'Ärchiv', 'Orders'), ('local_only', 'Sales', 'Common')");

  // Materialize exact reference snapshots via CREATE TABLE ... AS in a separate session so
  // the copy tables themselves do not appear inside session's live information_schema.
  Session ref_session(rt, 16 << 20);
  ref_session.RegisterTable("src_schemata", session.Execute("SELECT * FROM information_schema.schemata").table.value());
  ref_session.RegisterTable("src_tables", session.Execute("SELECT * FROM information_schema.tables").table.value());
  ref_session.RegisterTable("src_columns", session.Execute("SELECT * FROM information_schema.columns").table.value());
  ref_session.Execute("CREATE TABLE copy_schemata AS SELECT * FROM src_schemata");
  ref_session.Execute("CREATE TABLE copy_tables AS SELECT * FROM src_tables");
  ref_session.Execute("CREATE TABLE copy_columns AS SELECT * FROM src_columns");
  ref_session.Execute("CREATE TABLE local_meta(table_catalog VARCHAR, table_schema VARCHAR, table_name VARCHAR)");
  ref_session.Execute(
      "INSERT INTO local_meta VALUES "
      "('Alpha', 'Sales', 'Orders'), ('Älpha', 'Ärchiv', 'Orders'), ('local_only', 'Sales', 'Common')");

  int target_queries = 60;
  if (const char* env = std::getenv("QUIXOTE_INFO_SCHEMA_FUZZ_COUNT")) {
    const int parsed = std::atoi(env);
    if (parsed > 0) target_queries = parsed;
  }

  std::mt19937_64 rng(0xC47A106E5EED0001ULL);
  auto pick = [&](int n) -> int { return static_cast<int>(rng() % static_cast<uint64_t>(n)); };

  struct RelSpec {
    const char* info_name;
    const char* copy_name;
    const char* cat_col;
    const char* sch_col;
    const char* tbl_col;  // nullptr for schemata
    bool has_ord;         // true for columns
  };
  const RelSpec kRels[4] = {
      {"information_schema.schemata", "copy_schemata", "catalog_name", "schema_name", nullptr, false},
      {"information_schema.tables", "copy_tables", "table_catalog", "table_schema", "table_name", false},
      {"information_schema.columns", "copy_columns", "table_catalog", "table_schema", "table_name", true},
      {"local_meta", "local_meta", "table_catalog", "table_schema", "table_name", false},
  };
  const std::vector<std::string> kCatVals = {"Alpha", "Älpha", "alpha", "älpha", "ÄLPHA", "quixote", "local_only", "missing"};
  const std::vector<std::string> kSchVals = {"Sales", "sales", "Ärchiv", "main", "missing"};
  const std::vector<std::string> kTblVals = {"Orders", "Common", "Übersicht", "local_t", "missing"};
  const char* kJoinOps[] = {
      "INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN",
      "LEFT SEMI JOIN", "RIGHT SEMI JOIN", "LEFT ANTI JOIN", "RIGHT ANTI JOIN",
  };

  auto quote_sql = [](const std::string& s) { return "'" + s + "'"; };

  int executed = 0;
  int attempts = 0;
  int non_empty = 0;
  int asof_ok = 0;
  int using_ok = 0;
  int natural_ok = 0;
  int local_mix_ok = 0;
  int limit_ok = 0;
  int filtered_calls = 0;
  int skipped_catalog_queries = 0;
  (void)alpha->TakeCalls();
  (void)umlaut->TakeCalls();
  while (executed < target_queries && attempts < target_queries * 4) {
    ++attempts;
    const int num_rels = 2 + pick(2);  // 2 or 3 relations
    int rel_idx[3] = {pick(4), pick(4), pick(4)};
    if (rel_idx[0] == 3 && rel_idx[1] == 3 && (num_rels == 2 || rel_idx[2] == 3)) {
      rel_idx[pick(num_rels)] = pick(3);
    }
    const std::string alias[3] = {"t0", "t1", "t2"};
    const bool use_asof[2] = {pick(5) == 0, num_rels == 3 && pick(5) == 0};
    const bool use_using[2] = {!use_asof[0] && pick(6) == 0, num_rels == 3 && !use_asof[1] && pick(6) == 0};
    const bool use_natural[2] = {!use_asof[0] && !use_using[0] && pick(8) == 0,
                                 num_rels == 3 && !use_asof[1] && !use_using[1] && pick(8) == 0};
    const bool right_deep = num_rels == 3 && pick(2) == 0;

    // For ASOF, ensure both direct inputs have ordinal_position (columns) so the time predicate is valid.
    if (use_asof[0]) {
      rel_idx[0] = 2;
      rel_idx[1] = 2;
    }
    if (num_rels == 3 && use_asof[1]) {
      rel_idx[2] = 2;
      if (right_deep) rel_idx[1] = 2;
      else rel_idx[0] = 2;
    }
    // For USING / NATURAL, ensure both sides share table_catalog (tables/columns/local_meta).
    if (use_using[0] || use_natural[0]) {
      if (rel_idx[0] == 0) rel_idx[0] = 1 + pick(3);
      if (rel_idx[1] == 0) rel_idx[1] = 1 + pick(3);
    }
    if (num_rels == 3 && (use_using[1] || use_natural[1])) {
      if (rel_idx[2] == 0) rel_idx[2] = 1 + pick(3);
      if (rel_idx[right_deep ? 1 : 0] == 0) rel_idx[right_deep ? 1 : 0] = 1 + pick(3);
    }

    int jtype[2] = {pick(8), pick(8)};
    for (int k = 0; k < num_rels - 1; ++k) {
      if (use_asof[k]) jtype[k] = pick(2);  // INNER ASOF or LEFT ASOF
      if (use_using[k] || use_natural[k]) jtype[k] = pick(4);  // INNER/LEFT/RIGHT/FULL
    }

    // Track which leaves are visible in WHERE / SELECT (semi/anti hide non-returned side).
    bool visible[3] = {true, true, true};
    auto apply_vis = [&](int jt, std::vector<int> left_leaves, std::vector<int> right_leaves) {
      if (jt == 4 || jt == 6) {  // LEFT SEMI / LEFT ANTI
        for (int idx : right_leaves) visible[idx] = false;
      } else if (jt == 5 || jt == 7) {  // RIGHT SEMI / RIGHT ANTI
        for (int idx : left_leaves) visible[idx] = false;
      }
    };
    if (num_rels == 2) {
      apply_vis(jtype[0], {0}, {1});
    } else if (!right_deep) {
      apply_vis(jtype[0], {0}, {1});
      apply_vis(jtype[1], {0, 1}, {2});
    } else {
      apply_vis(jtype[1], {1}, {2});
      apply_vis(jtype[0], {0}, {1, 2});
    }

    std::vector<Value> params;
    auto add_param = [&](const std::string& v, bool as_null) -> std::string {
      if (as_null) params.push_back(Value::Null(Type::Utf8));
      else params.push_back(Value::Utf8(v));
      return "$" + std::to_string(params.size());
    };

    auto count_col_in = [&](const std::vector<int>& scope, const std::string& cname) {
      int cnt = 0;
      for (int idx : scope) {
        const auto& r = kRels[rel_idx[idx]];
        if (cname == r.cat_col || cname == r.sch_col || (r.tbl_col && cname == r.tbl_col)) ++cnt;
      }
      return cnt;
    };

    auto col_expr = [&](int leaf, const std::string& cname, const std::vector<int>& scope, bool allow_unqual) {
      if (allow_unqual && count_col_in(scope, cname) == 1 && pick(3) == 0) return cname;
      return alias[leaf] + "." + cname;
    };

    auto make_atom = [&](const std::vector<int>& scope, bool allow_unqual) -> std::string {
      const int leaf = scope[static_cast<size_t>(pick(static_cast<int>(scope.size())))];
      const auto& r = kRels[rel_idx[leaf]];
      const int which_col = r.tbl_col ? pick(3) : pick(2);
      const std::string cname = which_col == 0 ? r.cat_col : (which_col == 1 ? r.sch_col : r.tbl_col);
      const auto& pool = which_col == 0 ? kCatVals : (which_col == 1 ? kSchVals : kTblVals);
      const std::string ce = col_expr(leaf, cname, scope, allow_unqual);
      const int kind = pick(8);
      if (kind == 0) {
        const std::string& val = pool[static_cast<size_t>(pick(static_cast<int>(pool.size())))];
        return ce + " = " + (pick(3) == 0 ? add_param(val, false) : quote_sql(val));
      }
      if (kind == 1 && which_col == 0) {
        const std::string& val = kCatVals[static_cast<size_t>(pick(static_cast<int>(kCatVals.size())))];
        return "lower(" + ce + ") = " + (pick(3) == 0 ? add_param(val, false) : quote_sql(val));
      }
      if (kind == 2 && which_col == 0) {
        const bool folded = pick(2) == 0;
        std::string s = (folded ? "lower(" + ce + ")" : ce) + " IN (";
        const int nvals = 1 + pick(3);
        for (int v = 0; v < nvals; ++v) {
          if (v > 0) s += ", ";
          if (pick(5) == 0) {
            s += pick(2) == 0 ? "NULL" : add_param("", true);
          } else {
            const std::string& val = kCatVals[static_cast<size_t>(pick(static_cast<int>(kCatVals.size())))];
            s += pick(3) == 0 ? add_param(val, false) : quote_sql(val);
          }
        }
        return s + ")";
      }
      if (kind == 3) {
        return ce + (pick(2) == 0 ? " IS NULL" : " IS NOT NULL");
      }
      if (kind == 4) {
        return ce + " = " + (pick(2) == 0 ? "NULL" : add_param("", true));
      }
      if (kind == 5 && scope.size() >= 2) {
        const int other = scope[static_cast<size_t>(pick(static_cast<int>(scope.size())))];
        if (other != leaf) {
          const auto& r2 = kRels[rel_idx[other]];
          if (which_col == 0) return alias[leaf] + "." + r.cat_col + " = " + alias[other] + "." + r2.cat_col;
          if (which_col == 1) return alias[leaf] + "." + r.sch_col + " = " + alias[other] + "." + r2.sch_col;
          if (r2.tbl_col) return alias[leaf] + "." + r.tbl_col + " = " + alias[other] + "." + r2.tbl_col;
        }
      }
      // Fallback: plain equality
      const std::string& val = pool[static_cast<size_t>(pick(static_cast<int>(pool.size())))];
      return ce + " = " + quote_sql(val);
    };

    auto make_clause = [&](const std::vector<int>& scope, int min_terms, int max_terms, bool allow_unqual) {
      const int nterms = min_terms + pick(max_terms - min_terms + 1);
      std::string out;
      for (int t = 0; t < nterms; ++t) {
        if (t > 0) out += " AND ";
        if (pick(5) == 0) {
          out += "(" + make_atom(scope, allow_unqual) + " OR " + make_atom(scope, allow_unqual) + ")";
        } else {
          out += make_atom(scope, allow_unqual);
        }
      }
      return out;
    };

    auto make_join_sql = [&](const std::string& lhs_sql, const std::string& rhs_sql,
                             const std::vector<int>& l_scope, const std::vector<int>& r_scope,
                             int k) -> std::string {
      if (use_natural[k]) {
        const char* op = jtype[k] == 0 ? "NATURAL INNER JOIN"
                         : jtype[k] == 1 ? "NATURAL LEFT JOIN"
                         : jtype[k] == 2 ? "NATURAL RIGHT JOIN"
                                         : "NATURAL FULL JOIN";
        return "(" + lhs_sql + " " + op + " " + rhs_sql + ")";
      }
      if (use_using[k]) {
        const char* ucol = pick(2) == 0 ? "table_catalog" : "table_catalog, table_schema";
        return "(" + lhs_sql + " " + kJoinOps[jtype[k]] + " " + rhs_sql + " USING (" + ucol + "))";
      }
      std::vector<int> both = l_scope;
      both.insert(both.end(), r_scope.begin(), r_scope.end());
      if (use_asof[k]) {
        const char* op = jtype[k] == 0 ? "ASOF JOIN" : "LEFT ASOF JOIN";
        const int l_ord = l_scope.front();
        const int r_ord = r_scope.front();
        std::string on = alias[l_ord] + ".ordinal_position >= " + alias[r_ord] + ".ordinal_position";
        if (pick(2) == 0) {
          on += " AND " + alias[l_ord] + ".table_catalog = " + alias[r_ord] + ".table_catalog";
        }
        if (pick(2) == 0) {
          on += " AND " + make_clause(both, 1, 2, false);
        }
        return "(" + lhs_sql + " " + op + " " + rhs_sql + " ON " + on + ")";
      }
      std::string on = alias[l_scope.front()] + "." + kRels[rel_idx[l_scope.front()]].cat_col + " = " +
                       alias[r_scope.front()] + "." + kRels[rel_idx[r_scope.front()]].cat_col;
      if (pick(3) != 0) on += " AND " + make_clause(both, 1, 2, false);
      return "(" + lhs_sql + " " + kJoinOps[jtype[k]] + " " + rhs_sql + " ON " + on + ")";
    };

    auto build_from = [&](bool use_info) -> std::string {
      auto leaf_sql = [&](int i) {
        return std::string(use_info ? kRels[rel_idx[i]].info_name : kRels[rel_idx[i]].copy_name) + " AS " + alias[i];
      };
      if (num_rels == 2) {
        return make_join_sql(leaf_sql(0), leaf_sql(1), {0}, {1}, 0);
      }
      if (!right_deep) {
        std::vector<int> vis01;
        if (jtype[0] != 5 && jtype[0] != 7) vis01.push_back(0);
        if (jtype[0] != 4 && jtype[0] != 6) vis01.push_back(1);
        const std::string j0 = make_join_sql(leaf_sql(0), leaf_sql(1), {0}, {1}, 0);
        return make_join_sql(j0, leaf_sql(2), vis01, {2}, 1);
      }
      std::vector<int> vis12;
      if (jtype[1] != 5 && jtype[1] != 7) vis12.push_back(1);
      if (jtype[1] != 4 && jtype[1] != 6) vis12.push_back(2);
      const std::string j1 = make_join_sql(leaf_sql(1), leaf_sql(2), {1}, {2}, 1);
      return make_join_sql(leaf_sql(0), j1, {0}, vis12, 0);
    };

    // Important: build FROM once with a placeholder token so random params match between info and copy!
    const std::string info_from = build_from(true);
    std::string copy_from = info_from;
    for (const auto& r : kRels) {
      if (std::string_view(r.info_name) == r.copy_name) continue;
      for (size_t pos = 0; (pos = copy_from.find(r.info_name, pos)) != std::string::npos;) {
        copy_from.replace(pos, std::string(r.info_name).size(), r.copy_name);
        pos += std::string(r.copy_name).size();
      }
    }

    std::vector<int> vis_leaves;
    for (int i = 0; i < num_rels; ++i) {
      if (visible[i]) vis_leaves.push_back(i);
    }
    std::string select_list;
    for (int i : vis_leaves) {
      const auto& r = kRels[rel_idx[i]];
      if (!select_list.empty()) select_list += ", ";
      select_list += alias[i] + "." + r.cat_col + ", " + alias[i] + "." + r.sch_col;
      if (r.tbl_col) select_list += ", " + alias[i] + "." + r.tbl_col;
      if (r.has_ord) select_list += ", " + alias[i] + ".ordinal_position";
    }

    std::string where_sql;
    if (pick(5) != 0) {
      // Allow unqualified columns in WHERE (including USING/NATURAL merged columns!).
      const bool allow_unqual = true;
      where_sql = " WHERE " + make_clause(vis_leaves, 1, 3, allow_unqual);
      if (pick(4) == 0 && ((use_using[0] || use_natural[0]) || (num_rels == 3 && (use_using[1] || use_natural[1])))) {
        const std::string& val = kCatVals[static_cast<size_t>(pick(static_cast<int>(kCatVals.size())))];
        where_sql += " AND table_catalog = " + quote_sql(val);
      }
    }

    const bool has_limit = pick(5) == 0;
    std::string limit_sql;
    if (has_limit) {
      const int lim = pick(6);
      limit_sql = " LIMIT " + std::to_string(lim);
      if (pick(3) == 0) limit_sql += " OFFSET " + std::to_string(pick(3));
    }

    const std::string info_sql = "SELECT " + select_list + " FROM " + info_from + where_sql + limit_sql;
    const std::string copy_sql = "SELECT " + select_list + " FROM " + copy_from + where_sql + limit_sql;
    const std::string copy_full_sql = "SELECT " + select_list + " FROM " + copy_from + where_sql;

    std::optional<Table> info_tbl, copy_tbl;
    std::optional<ErrorCode> info_err, copy_err;
    (void)alpha->TakeCalls();
    (void)umlaut->TakeCalls();
    try {
      info_tbl = session.Execute(info_sql, params).table;
    } catch (const EngineError& e) {
      info_err = e.code();
    }
    try {
      copy_tbl = ref_session.Execute(copy_sql, params).table;
    } catch (const EngineError& e) {
      copy_err = e.code();
    }
    if (info_err || copy_err) {
      if (info_err != copy_err) {
        throw std::runtime_error("differential error mismatch on SQL: " + info_sql);
      }
      continue;
    }
    ++executed;
    const auto a_calls = alpha->TakeCalls();
    const auto u_calls = umlaut->TakeCalls();
    if (a_calls.empty() || u_calls.empty()) ++skipped_catalog_queries;
    for (const auto& c : a_calls) {
      if (c.schema || c.table) ++filtered_calls;
    }
    for (const auto& c : u_calls) {
      if (c.schema || c.table) ++filtered_calls;
    }
    if (use_asof[0] || (num_rels == 3 && use_asof[1])) ++asof_ok;
    if (use_using[0] || (num_rels == 3 && use_using[1])) ++using_ok;
    if (use_natural[0] || (num_rels == 3 && use_natural[1])) ++natural_ok;
    if (rel_idx[0] == 3 || rel_idx[1] == 3 || (num_rels == 3 && rel_idx[2] == 3)) ++local_mix_ok;
    if (has_limit) ++limit_ok;

    auto info_rows = SerializeRows(*info_tbl);
    auto copy_rows = SerializeRows(*copy_tbl);
    if (!info_rows.empty()) ++non_empty;
    std::sort(info_rows.begin(), info_rows.end());
    std::sort(copy_rows.begin(), copy_rows.end());
    if (!has_limit) {
      if (info_rows != copy_rows) {
        throw std::runtime_error("differential row mismatch on SQL: " + info_sql +
                                 " (info=" + std::to_string(info_rows.size()) +
                                 ", copy=" + std::to_string(copy_rows.size()) + ")");
      }
    } else {
      if (info_rows.size() != copy_rows.size()) {
        throw std::runtime_error("differential LIMIT row count mismatch on SQL: " + info_sql);
      }
      auto full_tbl = ref_session.Execute(copy_full_sql, params).table.value();
      auto full_rows = SerializeRows(full_tbl);
      std::map<std::string, int> avail;
      for (const auto& row : full_rows) ++avail[row];
      for (const auto& row : info_rows) {
        auto it = avail.find(row);
        if (it == avail.end() || it->second == 0) {
          throw std::runtime_error("differential LIMIT row missing from full result on SQL: " + info_sql);
        }
        --it->second;
      }
    }
  }
  CHECK(executed == target_queries);
  CHECK(non_empty > 0);
  CHECK(asof_ok > 0);
  CHECK(using_ok > 0);
  CHECK(natural_ok > 0);
  CHECK(local_mix_ok > 0);
  CHECK(limit_ok > 0);
  CHECK(filtered_calls > 0);
  CHECK(skipped_catalog_queries > 0);
  if (std::getenv("QUIXOTE_INFO_SCHEMA_FUZZ_COUNT")) {
    std::cout << "fuzz: executed=" << executed << " attempts=" << attempts
              << " non_empty=" << non_empty << " asof=" << asof_ok
              << " using=" << using_ok << " natural=" << natural_ok
              << " local_mix=" << local_mix_ok << " limit=" << limit_ok
              << " filtered_calls=" << filtered_calls
              << " skipped_catalog_queries=" << skipped_catalog_queries << "\n";
  }
}

}  // namespace

int main() {
  FilterRoutingAndOfflineIsolation();
  StatementSnapshotConsistency();
  BatchedEarlyStop();
  ShowTablesScopingAndLocalPreservation();
  CancelPendingListing();
  RejectInvalidUtf8AndCycles();
  UnicodeCaseAndJoinRoutingEdgeCases();
  NestedListingStackLimit();
  NestedRetainedCatalogReplacement();
  UntouchedOfflineReplacementNeverContactsOffline();
  RandomizedInfoSchemaJoinDifferential();
#ifdef QUIXOTE_TEST_ADBC
  AdbcGetObjectsDiscovery();
#endif
  std::cout << "catalog_enumeration_test passed\n";
  return 0;
}
