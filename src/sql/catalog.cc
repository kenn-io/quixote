// SPDX-License-Identifier: MIT
#include "sql/catalog.h"

#include <atomic>
#include "cancel_token.h"
#include "file_error.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "made_once.h"
#include "table_function.h"
#include "nested.h"
#include "quixote/error.h"
#include "path_text.h"
#include "runtime.h"
#include "sort.h"
#include <algorithm>
#include <filesystem>
#include <iterator>
#include <unordered_set>

namespace quixote::detail {

std::string FoldAscii(std::string_view text) {
  std::string out(text);
  for (char& c : out) {
    if (c >= 'A' && c <= 'Z') c = static_cast<char>(c + ('a' - 'A'));
  }
  return out;
}

namespace {
const DatabaseCatalog::Version& EmptyVersion() {
  return MadeOnce([] { return DatabaseCatalog::Version(std::make_shared<const DatabaseCatalog::Entries>()); });
}
}  // namespace

std::vector<std::string> ResolvePrimaryKey(std::string_view table, const Schema& schema, const std::vector<std::string>& columns) {
  if (columns.empty()) throw EngineError(ErrorCode::Invalid, "a primary key needs at least one column");
  std::vector<std::string> resolved;
  for (const auto& column : columns) {
    const auto folded = FoldAscii(column);
    const auto matches = [&](const Field& f) { return FoldAscii(f.name) == folded; };
    const auto field = std::ranges::find_if(schema.fields, matches);
    if (field == schema.fields.end())
      throw EngineError(ErrorCode::Invalid, "primary key column not found in " + std::string(table) + ": " + column);
    if (std::ranges::count_if(schema.fields, matches) > 1)
      throw EngineError(ErrorCode::Invalid, "primary key column is ambiguous in " + std::string(table) + ": " + column);
    if (std::ranges::find(resolved, field->name) != resolved.end())
      throw EngineError(ErrorCode::Invalid, "primary key column listed twice: " + column);
    resolved.push_back(field->name);
  }
  return resolved;
}

DatabaseCatalog::DatabaseCatalog(std::string default_catalog, std::string default_schema)
    : default_catalog_(std::move(default_catalog)), default_schema_(std::move(default_schema)),
      entries_(EmptyVersion()) {}

DatabaseCatalog::Key DatabaseCatalog::MakeKey(std::string_view schema, std::string_view name) const {
  return {FoldAscii(schema.empty() ? std::string_view(default_schema_) : schema), FoldAscii(name)};
}

DatabaseCatalog::Version DatabaseCatalog::Current() const {
  std::lock_guard lock(mutex_);
  return entries_;
}

std::optional<StoredCatalogObject> DatabaseCatalog::Find(const Version& version, std::string_view schema,
                                                         std::string_view name) const {
  auto it = version->find(MakeKey(schema, name));
  if (it == version->end()) return std::nullopt;
  return it->second;
}

DatabaseCatalog::Version DatabaseCatalog::Replace(std::string schema, std::string name, SharedCatalogPayload payload,
                                                  bool replace) {
  if (name.empty()) throw EngineError(ErrorCode::Invalid, "table or view name must be nonempty");
  if (schema.empty()) schema = default_schema_;
  auto key = MakeKey(schema, name);
  std::lock_guard lock(mutex_);
  if (!replace && entries_->count(key)) throw EngineError(ErrorCode::Invalid, "catalog object already exists: " + name);
  auto next = std::make_shared<Entries>(*entries_);
  next->insert_or_assign(std::move(key), StoredCatalogObject{default_catalog_, std::move(schema), std::move(name),
                                                             std::move(payload)});
  return std::exchange(entries_, std::move(next));
}

DatabaseCatalog::Version DatabaseCatalog::DeclarePrimaryKey(std::string_view schema, std::string_view name,
                                                            const std::vector<std::string>& columns,
                                                            const std::function<bool()>& cancelled) {
  const auto key = MakeKey(schema, name);
  std::lock_guard lock(mutex_);
  if (cancelled && cancelled()) ThrowCancelled();
  auto it = entries_->find(key);
  if (it == entries_->end()) return nullptr;
  if (it->second.kind() == CatalogObjectKind::View)
    throw EngineError(ErrorCode::Invalid, "a view cannot have a declared primary key: " + std::string(name));
  auto resolved = ResolvePrimaryKey(name, it->second.table_schema(), columns);
  auto next = std::make_shared<Entries>(*entries_);
  next->at(key).primary_key = std::move(resolved);
  return std::exchange(entries_, std::move(next));
}

DatabaseCatalog::Version DatabaseCatalog::Remove(std::string_view schema, std::string_view name,
                                                 std::optional<CatalogObjectKind> expected_kind,
                                                 const std::function<bool()>& cancelled) {
  const auto key = MakeKey(schema, name);
  std::lock_guard lock(mutex_);
  if (cancelled && cancelled()) ThrowCancelled();
  auto it = entries_->find(key);
  if (it == entries_->end()) return nullptr;
  if (expected_kind && it->second.kind() != *expected_kind) {
    throw EngineError(ErrorCode::Invalid,
        std::string("catalog object ") + std::string(name) + " is not a " +
        (*expected_kind == CatalogObjectKind::View ? "view" : "table"));
  }
  auto next = std::make_shared<Entries>(*entries_);
  next->erase(key);
  return std::exchange(entries_, std::move(next));
}

DatabaseCatalog::Version DatabaseCatalog::With(const Version& base, std::string schema, std::string name,
                                               const SharedCatalogPayload& payload,
                                               std::vector<std::string> primary_key) const {
  if (name.empty()) throw EngineError(ErrorCode::Invalid, "table or view name must be nonempty");
  if (schema.empty()) schema = default_schema_;
  auto next = std::make_shared<Entries>(*base);
  auto key = MakeKey(schema, name);
  StoredCatalogObject object{default_catalog_, std::move(schema), std::move(name), payload};
  object.primary_key = std::move(primary_key);
  next->insert_or_assign(std::move(key), std::move(object));
  return next;
}

DatabaseCatalog::Version DatabaseCatalog::Without(const Version& base, std::string_view name) const {
  const auto key = MakeKey(default_schema_, name);
  auto it = base->find(key);
  if (it == base->end()) return base;
  auto next = std::make_shared<Entries>(*base);
  next->erase(key);
  return next;
}

DatabaseCatalog::Version DatabaseCatalog::TakeAll() noexcept {
  std::lock_guard lock(mutex_);
  return std::exchange(entries_, EmptyVersion());
}

namespace {
// The first `kept` batches of a table, and others behind them.
Table WithBatches(const Table& table, size_t kept, std::span<const Batch> others) {
  std::pmr::vector<Batch> batches(std::pmr::new_delete_resource());
  batches.reserve(kept + others.size());
  batches.insert(batches.end(), table.batches().begin(), table.batches().begin() + static_cast<std::ptrdiff_t>(kept));
  batches.insert(batches.end(), others.begin(), others.end());
  auto longer = MakeTable(table.schema(), {}, std::move(batches), kept);
  // What the new batches keep is not known, so it has to be added up again some time. The values that were made anew
  // count for that, now also those of the batches that `others` replaces.
  auto made_anew = -std::min<int64_t>(SpareBytes(table), 0);
  for (const auto& batch : table.batches().subspan(kept)) made_anew += static_cast<int64_t>(batch.num_rows() * table.schema().fields.size());
  SetSpareBytes(longer, -made_anew);
  return longer;
}
}  // namespace

DatabaseCatalog::IngestStatus DatabaseCatalog::IngestTable(std::string schema, std::string name,
                                                           Table data, IngestMode mode,
                                                           const std::function<bool()>& cancelled,
                                                           Version* retired, const Appended* appended, const Table* rows) {
  if (name.empty()) throw EngineError(ErrorCode::Invalid, "target table name must be nonempty");
  if (schema.empty()) schema = default_schema_;
  auto key = MakeKey(schema, name);
  Version local;  // released after the lock, or by the caller through `retired`
  Version& previous = retired ? *retired : local;
  std::lock_guard lock(mutex_);
  if (cancelled && cancelled()) return IngestStatus::Cancelled;
  auto it = entries_->find(key);
  auto publish = [&](Table table) -> IngestStatus {
    if (cancelled && cancelled()) return IngestStatus::Cancelled;
    auto next = std::make_shared<Entries>(*entries_);
    next->insert_or_assign(key, StoredCatalogObject{default_catalog_, schema, name, TableCatalogEntry{std::move(table)}});
    previous = std::exchange(entries_, std::move(next));
    return IngestStatus::Ok;
  };
  switch (mode) {
    case IngestMode::Create:
      if (it != entries_->end()) return IngestStatus::AlreadyExists;
      return publish(std::move(data));
    case IngestMode::Replace:
      return publish(std::move(data));
    case IngestMode::Append:
    case IngestMode::CreateAppend:
      break;
  }
  if (it == entries_->end()) {
    if (mode == IngestMode::Append) return IngestStatus::NotFound;
    return publish(std::move(data));
  }
  const auto* existing = std::get_if<TableCatalogEntry>(&it->second.payload);
  if (!existing) return IngestStatus::AlreadyExists;
  if (existing->unread) return IngestStatus::SchemaMismatch;
  if (appended && appended->version == it->second.version) return publish(appended->table);
  if (existing->scan) return IngestStatus::SchemaMismatch;
  const auto& added = rows ? *rows : data;
  if (existing->table.schema() != added.schema()) return IngestStatus::SchemaMismatch;
  return publish(WithBatches(existing->table, existing->table.batches().size(), added.batches()));
}

namespace {
// The batches of `table` and the rows of `added` behind them. A few rows join the batches before them that are not
// larger, as one new batch. So with one row at a time, sizes grow as in 1, 2, 4 and so on: each row is copied once for
// each doubling, and the table has few batches, which queries read faster. A batch that has enough rows or bytes for
// one step of a query stays as it is, and so do large rows, such as long texts: a batch less saves a query about a
// microsecond, and to copy 32 KB takes longer. Nothing if there is nothing to join.
std::optional<Table> AppendRows(const std::shared_ptr<MemoryLedger>& ledger, const Table& table, const Table& added) {
  constexpr uint64_t kMostRows = 32768, kMostRowBytes = 32 << 10;
  const auto most_bytes = joined_batch_bytes;
  const auto& schema = table.schema();
  uint64_t rows = 0, bytes = 0;
  const auto fits = [&](const Batch& batch) {
    if (batch.num_rows() > kMostRows - rows) return false;
    auto size = bytes;
    for (size_t c = 0; c < schema.fields.size() && size <= most_bytes; ++c)
      size += ColumnRangeBytes(schema.fields[c].type, Columns(batch)[c], 0, batch.num_rows());
    if (size > most_bytes || size > (rows + batch.num_rows()) * kMostRowBytes) return false;
    rows += batch.num_rows();
    bytes = size;
    return true;
  };
  if (!std::ranges::all_of(added.batches(), fits)) return {};
  const auto stored = table.batches();
  auto kept = stored.size();
  while (kept && stored[kept - 1].num_rows() <= rows && fits(stored[kept - 1])) --kept;
  if (rows && kept == stored.size() && added.batches().size() == 1) return {};

  std::vector<Batch> joined;
  if (rows) {
    std::vector<Batch> small(stored.begin() + static_cast<std::ptrdiff_t>(kept), stored.end());
    small.insert(small.end(), added.batches().begin(), added.batches().end());
    // Memory for the copy, its padding, and the list of rows to copy, if so much is free. A query that comes meanwhile
    // can wait for it.
    struct Notice {
      MemoryLedger& ledger;
      ~Notice() { ledger.NotifyRelease(); }
    } const after_the_budget{*ledger};
    const auto needed = 2 * bytes + rows * sizeof(SortRow) + (schema.fields.size() + 8) * 1024;
    const auto runtime = ledger->observer.lock();
    const auto budget = runtime ? runtime->TryReserve(needed) : nullptr;
    if (!budget) return {};
    BudgetResource scratch(budget);
    std::pmr::vector<SortRow> order(&scratch);
    order.reserve(rows);
    for (size_t b = 0; b < small.size(); ++b)
      for (uint64_t row = 0; row < small[b].num_rows(); ++row) order.push_back({b, row});
    joined.push_back(MaterializeRows(budget, &scratch, schema, small, order));
    ExportBatch(joined.back());
  }
  return WithBatches(table, kept, joined);
}
}  // namespace

uint64_t NextCatalogVersion() noexcept {
  static std::atomic<uint64_t> next{0};
  return next.fetch_add(1, std::memory_order_relaxed) + 1;
}

DatabaseCatalog::RewriteStatus DatabaseCatalog::RewriteTable(std::string_view schema, std::string_view name,
                                                             uint64_t expected_version, Table replacement,
                                                             const std::function<bool()>& cancelled,
                                                             Version* retired) {
  const auto key = MakeKey(schema.empty() ? std::string_view(default_schema_) : schema, name);
  Version local;  // released after the lock, or by the caller through `retired`
  Version& previous = retired ? *retired : local;
  std::lock_guard lock(mutex_);
  if (cancelled && cancelled()) return RewriteStatus::Cancelled;
  auto it = entries_->find(key);
  if (it == entries_->end() || it->second.version != expected_version ||
      !std::holds_alternative<TableCatalogEntry>(it->second.payload))
    return RewriteStatus::Changed;
  auto next = std::make_shared<Entries>(*entries_);
  auto stored = it->second;
  stored.payload = TableCatalogEntry{std::move(replacement)};
  stored.version = NextCatalogVersion();
  stored.primary_key.clear();  // nothing checked the new rows against it
  next->insert_or_assign(key, std::move(stored));
  previous = std::exchange(entries_, std::move(next));
  return RewriteStatus::Ok;
}

void DatabaseCatalog::Put(std::string schema, std::string name, SharedCatalogPayload payload, bool replace) {
  (void)Replace(std::move(schema), std::move(name), std::move(payload), replace);
}

bool DatabaseCatalog::Drop(std::string_view schema, std::string_view name,
                           std::optional<CatalogObjectKind> expected_kind) {
  return Remove(schema, name, expected_kind) != nullptr;
}

std::optional<StoredCatalogObject> DatabaseCatalog::Lookup(std::string_view schema, std::string_view name) const {
  return Find(Current(), schema, name);
}

std::optional<StoredCatalogObject> CatalogSnapshot::FindTemp(std::string_view name) const {
  return temp_catalog->Find(temp, temp_catalog->default_schema(), name);
}

std::optional<StoredCatalogObject> CatalogSnapshot::FindMain(std::string_view schema, std::string_view name) const {
  return main_catalog->Find(main, schema, name);
}

SessionCatalog::SessionCatalog(std::shared_ptr<DatabaseCatalog> shared_database, std::shared_ptr<MemoryLedger> ledger)
    : database(std::move(shared_database)),
      temp(std::make_shared<DatabaseCatalog>("quixote", "temp")),
      owns_database_(!database), ledger_(std::move(ledger)) {
  if (owns_database_) database = std::make_shared<DatabaseCatalog>("quixote", "main");
  if (ledger_ && ledger_->memory_limit) most_kept_bytes = std::min(most_kept_bytes, ledger_->memory_limit / 8);
}

CatalogSnapshot SessionCatalog::Snapshot() const {
  std::lock_guard lock(admission_);
  if (closed_) return {temp, database, EmptyVersion(), EmptyVersion(), {}, {}, {}, {}, {}};
  return {temp, database, temp->Current(), database->Current(), hosts_, functions_, table_functions_, aggregates_,
          enabled_formats_};
}

std::shared_ptr<const RegisteredCatalog> CatalogSnapshot::FindHostEntry(std::string_view catalog) const {
  return detail::FindHostEntry(hosts, catalog);
}

std::shared_ptr<Catalog> CatalogSnapshot::FindHost(std::string_view catalog) const { return detail::FindHost(hosts, catalog); }

std::shared_ptr<const RegisteredCatalog> FindHostEntry(const std::shared_ptr<const HostCatalogs>& hosts,
                                                       std::string_view catalog) {
  if (!hosts) return {};
  const auto found = hosts->find(FoldAscii(catalog));
  return found == hosts->end() ? nullptr : found->second;
}

std::shared_ptr<Catalog> FindHost(const std::shared_ptr<const HostCatalogs>& hosts, std::string_view catalog) {
  const auto found = FindHostEntry(hosts, catalog);
  return found ? found->catalog : nullptr;
}

void SessionCatalog::CheckOpen() const {
  std::lock_guard lock(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
}

// Mutations take the payload by value: on any exit, including an exception, it is
// destroyed after the locks below are released, as are the versions they replace.
// Both catalogs are locked together so new versions are built from the current ones
// and published with non-throwing pointer swaps.

bool SessionCatalog::PutObject(bool temporary, std::string name, SharedCatalogPayload payload, Existing existing,
                               const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  auto& target = temporary ? *temp : *database;
  std::lock_guard lock(target.mutex_);
  if (cancelled && cancelled()) ThrowCancelled();
  if (existing != Existing::Replace && target.entries_->count(target.MakeKey(target.default_schema(), name))) {
    if (existing == Existing::Skip) return false;
    throw EngineError(ErrorCode::Invalid, "catalog object already exists: " + name);
  }
  auto next = target.With(target.entries_, target.default_schema(), std::move(name), payload);
  previous = std::exchange(target.entries_, std::move(next));
  return true;
}

DatabaseCatalog::IngestStatus SessionCatalog::Ingest(DatabaseCatalog& target, std::string schema, std::string name,
                                                    Table data, DatabaseCatalog::IngestMode mode,
                                                    const std::function<bool()>& cancelled,
                                                    const std::function<Table(const RegisteredScan&)>& materialize_scan) {
  using Mode = DatabaseCatalog::IngestMode;
  const bool appends = mode == Mode::Append || mode == Mode::CreateAppend;
  for (;;) {
    // Rows for a stored table take its schema. That looks for nulls, so it happens before the locks.
    const auto stored = appends ? target.Lookup(schema, name) : std::nullopt;
    const auto* table = stored ? std::get_if<TableCatalogEntry>(&stored->payload) : nullptr;
    const auto* columns = table ? &table->table.schema() : nullptr;
    std::optional<Table> rows;
    if (columns && *columns != data.schema() && SameColumns(*columns, data.schema())) rows = WithSchema(data, *columns);
    std::optional<DatabaseCatalog::Appended> appended;
    if (const auto& added = rows ? *rows : data; columns && *columns == added.schema() && !table->unread) {
      if (table->scan) {
        if (!materialize_scan) return DatabaseCatalog::IngestStatus::SchemaMismatch;
        const Table base = materialize_scan(*table->scan);
        try {
          if (ledger_) {
            if (auto joined = AppendRows(ledger_, base, added))
              appended = DatabaseCatalog::Appended{stored->version, std::move(*joined)};
          }
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;  // The rows also fit without the copy.
        }
        if (!appended)
          appended = DatabaseCatalog::Appended{stored->version, WithBatches(base, base.batches().size(), added.batches())};
      } else if (ledger_) {
        try {
          if (auto joined = AppendRows(ledger_, table->table, added))
            appended = DatabaseCatalog::Appended{stored->version, std::move(*joined)};
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;  // The rows also fit without the copy.
        }
      }
    }
    if (cancelled && cancelled()) return DatabaseCatalog::IngestStatus::Cancelled;
    DatabaseCatalog::Version retired;  // released after the session lock: its foreign data may re-enter
    {
      std::lock_guard admission(admission_);
      if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
      // `data` stays here until the lock is released, because its memory can be the host's.
      const auto status = target.IngestTable(schema, name, data, mode, cancelled, &retired, appended ? &*appended : nullptr,
                                             rows ? &*rows : nullptr);
      if (status != DatabaseCatalog::IngestStatus::SchemaMismatch) return status;
    }
    // Another session can have created or replaced the table meanwhile. Then its present columns count.
    const auto now = target.Lookup(schema, name);
    if ((now ? now->version : 0) == (stored ? stored->version : 0)) return DatabaseCatalog::IngestStatus::SchemaMismatch;
  }
}

DatabaseCatalog::RewriteStatus SessionCatalog::Rewrite(DatabaseCatalog& target, std::string_view schema,
                                                      std::string_view name, uint64_t expected_version,
                                                      Table replacement, const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version retired;  // released after the session lock: its foreign data may re-enter
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  return target.RewriteTable(schema, name, expected_version, std::move(replacement), cancelled, &retired);
}

void SessionCatalog::Register(bool temporary, std::string name, SharedCatalogPayload payload,
                              const std::vector<std::string>& primary_key) {
  std::vector<std::string> key;
  if (!primary_key.empty()) key = ResolvePrimaryKey(name, SchemaOf(payload), primary_key);
  DatabaseCatalog::Version previous_temp, previous_main;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  std::scoped_lock both(temp->mutex_, database->mutex_);
  DatabaseCatalog::Version next_temp, next_main;
  if (temporary) {
    // A shared main schema belongs to other sessions too; there the temporary name shadows it.
    next_main = owns_database_ ? database->Without(database->entries_, name) : database->entries_;
    next_temp = temp->With(temp->entries_, temp->default_schema(), std::move(name), payload, std::move(key));
  } else {
    next_temp = temp->Without(temp->entries_, name);
    next_main = database->With(database->entries_, database->default_schema(), std::move(name), payload, std::move(key));
  }
  previous_temp = std::exchange(temp->entries_, std::move(next_temp));
  previous_main = std::exchange(database->entries_, std::move(next_main));
}

bool SessionCatalog::DropVisible(std::string_view schema, std::string_view name, CatalogObjectKind kind,
                                 const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  if (cancelled && cancelled()) ThrowCancelled();
  const auto folded = FoldAscii(schema);
  const bool use_temp = folded == "temp" || (folded.empty() && temp->Lookup(temp->default_schema(), name));
  previous = use_temp ? temp->Remove(temp->default_schema(), name, kind, cancelled)
                      : database->Remove(database->default_schema(), name, kind, cancelled);
  return previous != nullptr;
}

bool SessionCatalog::Unregister(std::string_view name) {
  DatabaseCatalog::Version previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  previous = temp->Remove(temp->default_schema(), name);
  if (!previous) previous = database->Remove(database->default_schema(), name);
  return previous != nullptr;
}

bool SessionCatalog::DeclarePrimaryKey(std::string_view schema, std::string_view name,
                                       const std::vector<std::string>& columns, const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  if (cancelled && cancelled()) ThrowCancelled();
  const auto folded = FoldAscii(schema);
  if (folded.empty() || folded == "temp")
    previous = temp->DeclarePrimaryKey(temp->default_schema(), name, columns, cancelled);
  if (!previous && folded != "temp")
    previous = database->DeclarePrimaryKey(database->default_schema(), name, columns, cancelled);
  return previous != nullptr;
}

// Publishes a new version of `entries` that has `value` for `name`, or no entry when `value` is
// null. The caller destroys what is returned after it releases the admission lock, also when
// an allocation fails, because the host's code can run then.
template <class Map>
static std::shared_ptr<const Map> Publish(std::shared_ptr<const Map>& entries, std::string name,
                                          typename Map::mapped_type value) {
  auto next = entries ? std::make_shared<Map>(*entries) : std::make_shared<Map>();
  if (value) next->insert_or_assign(std::move(name), std::move(value));
  else next->erase(name);
  return std::exchange(entries, std::move(next));
}

template <class Map>
void SessionCatalog::Put(std::shared_ptr<const Map>& entries, std::string_view name, typename Map::mapped_type value,
                         const std::function<void(const std::string& key)>& check) {
  std::shared_ptr<const Map> previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  if (check) check(FoldAscii(name));
  previous = Publish(entries, FoldAscii(name), value);
}

// Fails if the host has a function of another kind by this name.
template <class Map>
static void RefuseTaken(const std::shared_ptr<const Map>& others, const std::string& key, std::string_view name,
                        std::string_view kind) {
  if (others && others->contains(key))
    throw EngineError(ErrorCode::Invalid, "cannot register function '" + std::string(name) + "': there is " +
                                              std::string(kind) + " function with that name");
}

template <class Map>
bool SessionCatalog::Remove(std::shared_ptr<const Map>& entries, std::string_view name) {
  const auto key = FoldAscii(name);
  std::shared_ptr<const Map> previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  if (!entries || !entries->contains(key)) return false;
  previous = Publish(entries, key, nullptr);
  return true;
}

void SessionCatalog::RegisterHost(std::string_view name, std::shared_ptr<Catalog> catalog) {
  auto entry = std::make_shared<const RegisteredCatalog>(RegisteredCatalog{std::string(name), std::move(catalog)});
  Put(hosts_, name, std::move(entry));
}
bool SessionCatalog::UnregisterHost(std::string_view name) { return Remove(hosts_, name); }

void SessionCatalog::RegisterFunction(HostFunction function) {
  const auto shared = std::make_shared<const HostFunction>(std::move(function));
  Put(functions_, shared->name, shared,
      [&](const std::string& key) { RefuseTaken(aggregates_, key, shared->name, "an aggregate"); });
}
bool SessionCatalog::UnregisterFunction(std::string_view name) { return Remove(functions_, name); }

void SessionCatalog::RegisterAggregate(HostAggregate aggregate) {
  const auto shared = std::make_shared<const HostAggregate>(std::move(aggregate));
  Put(aggregates_, shared->name, shared,
      [&](const std::string& key) { RefuseTaken(functions_, key, shared->name, "a scalar"); });
}
bool SessionCatalog::UnregisterAggregate(std::string_view name) { return Remove(aggregates_, name); }
std::shared_ptr<const HostAggregates> SessionCatalog::Aggregates() const {
  std::lock_guard lock(admission_);
  return aggregates_;
}

void SessionCatalog::RegisterTableFunction(HostTableFunction function) {
  const auto shared = std::make_shared<const HostTableFunction>(std::move(function));
  Put(table_functions_, shared->name, shared);
}
bool SessionCatalog::UnregisterTableFunction(std::string_view name) { return Remove(table_functions_, name); }

void SessionCatalog::Close() noexcept {
  DatabaseCatalog::Version temp_entries, main_entries;
  std::shared_ptr<const HostCatalogs> hosts;
  std::unique_ptr<KeptFiles> kept;
  std::shared_ptr<const HostFunctions> functions;
  std::shared_ptr<const HostTableFunctions> table_functions;
  std::shared_ptr<const HostAggregates> aggregates;
  std::shared_ptr<const EnabledFormats> enabled_formats;
  std::lock_guard lock(admission_);
  closed_ = true;
  {
    std::lock_guard kept_lock(kept_mutex_);
    kept = std::move(kept_);
  }
  hosts.swap(hosts_);
  functions.swap(functions_);
  table_functions.swap(table_functions_);
  aggregates.swap(aggregates_);
  enabled_formats.swap(enabled_formats_);
  temp_entries = temp->TakeAll();
  if (owns_database_) main_entries = database->TakeAll();
}

FileFormatSqlHooks SessionCatalog::GetFormatHooks(std::string_view format) {
  std::lock_guard lock(hooks_mutex_);
  const auto it = format_hooks_.find(format);
  return it == format_hooks_.end() ? FileFormatSqlHooks{} : it->second;
}

void SessionCatalog::SetFormatHooks(std::string format, FileFormatSqlHooks hooks) {
  std::shared_ptr<const EnabledFormats> previous;
  std::lock_guard admission(admission_);
  auto next = std::make_shared<EnabledFormats>();
  {
    std::lock_guard lock(hooks_mutex_);
    format_hooks_[std::move(format)] = std::move(hooks);
    next->reserve(format_hooks_.size());
    for (const auto& [name, entry] : format_hooks_) {
      if (entry.scan) next->push_back(name);
    }
  }
  if (!closed_) previous = std::exchange(enabled_formats_, std::move(next));
}

std::shared_ptr<const OpenedFiles> SessionCatalog::FindOpened(const std::string& format, const std::vector<std::string>& paths,
                                                              const FileScanOptions& options) {
  std::list<KeptFiles::Entry> dropped;
  std::lock_guard lock(kept_mutex_);
  if (!kept_) return {};
  std::shared_ptr<const OpenedFiles> files;
  if (const auto found = kept_->places.find(std::tie(format, paths, options)); found != kept_->places.end()) {
    kept_->entries.splice(kept_->entries.begin(), kept_->entries, found->second);
    files = found->second->files;
  }
  DropOldest(dropped);  // Statements can have made any of them grow since the last time.
  return files;
}

void SessionCatalog::KeepOpened(std::string format, std::vector<std::string> paths, const FileScanOptions& options,
                                std::shared_ptr<const OpenedFiles> files) {
  KeptFiles::Key key{std::move(format), std::move(paths), options};
  std::list<KeptFiles::Entry> dropped;
  std::scoped_lock lock(admission_, kept_mutex_);
  if (closed_) return;
  if (!kept_) kept_ = std::make_unique<KeptFiles>();
  auto& [entries, places, bytes] = *kept_;
  if (const auto old = places.find(key); old != places.end()) Drop(old->second, dropped);
  if (files && files->held->bytes() <= most_kept_bytes) {
    entries.push_front({std::move(files), {}});
    try {
      entries.front().place = places.emplace(std::move(key), entries.begin()).first;
    } catch (...) {
      entries.pop_front();
      throw;
    }
    entries.front().files->held->Join(bytes);
  }
  DropOldest(dropped);
}

void SessionCatalog::DropOpened(const std::string& format, const std::vector<std::string>& paths, const FileScanOptions& options,
                                const OpenedFiles& files) noexcept {
  std::list<KeptFiles::Entry> dropped;
  std::lock_guard lock(kept_mutex_);
  if (!kept_) return;
  const auto found = kept_->places.find(std::tie(format, paths, options));
  if (found != kept_->places.end() && found->second->files.get() == &files) Drop(found->second, dropped);
}

void SessionCatalog::Drop(std::list<KeptFiles::Entry>::iterator entry, std::list<KeptFiles::Entry>& dropped) noexcept {
  entry->files->held->Leave();
  kept_->places.erase(entry->place);
  dropped.splice(dropped.end(), kept_->entries, entry);
}

void SessionCatalog::DropOldest(std::list<KeptFiles::Entry>& dropped) noexcept {
  while (!kept_->entries.empty() && kept_->bytes->load(std::memory_order_relaxed) > static_cast<int64_t>(most_kept_bytes))
    Drop(std::prev(kept_->entries.end()), dropped);
}

bool KnownFileFormat(std::string_view format) { return format == "parquet" || format == "vortex"; }

std::string FileFormatLabel(std::string_view format) {
  std::string label(format);
  if (!label.empty() && label[0] >= 'a' && label[0] <= 'z') label[0] = static_cast<char>(label[0] - 'a' + 'A');
  return label;
}

namespace {

bool HasGlob(std::string_view s) {
  return s.find_first_of("*?[") != std::string_view::npos;
}

std::pair<bool, size_t> MatchCharClass(std::string_view pattern, size_t pi, char ch) {
  size_t start = pi + 1;
  bool negate = false;
  if (start < pattern.size() && (pattern[start] == '!' || pattern[start] == '^')) {
    negate = true;
    ++start;
  }
  size_t close = start;
  if (close < pattern.size() && pattern[close] == ']') ++close;
  while (close < pattern.size() && pattern[close] != ']') ++close;
  if (close >= pattern.size()) return {ch == '[', pi + 1};
  bool matched = false;
  const auto uch = static_cast<unsigned char>(ch);
  for (size_t k = start; k < close; ++k) {
    if (k + 2 < close && pattern[k + 1] == '-') {
      const auto lo = static_cast<unsigned char>(pattern[k]);
      const auto hi = static_cast<unsigned char>(pattern[k + 2]);
      if (lo <= uch && uch <= hi) matched = true;
      k += 2;
    } else if (static_cast<unsigned char>(pattern[k]) == uch) {
      matched = true;
    }
  }
  return {negate ? !matched : matched, close + 1};
}

bool GlobSegmentMatch(std::string_view pattern, std::string_view text) {
  size_t pi = 0;
  size_t ti = 0;
  size_t star_p = std::string_view::npos;
  size_t star_t = 0;
  while (ti < text.size()) {
    if (pi < pattern.size() && pattern[pi] == '*') {
      star_p = pi++;
      star_t = ti;
    } else if (pi < pattern.size() && pattern[pi] == '?') {
      ++pi;
      ++ti;
    } else if (pi < pattern.size() && pattern[pi] == '[') {
      auto [ok, next_pi] = MatchCharClass(pattern, pi, text[ti]);
      if (ok) {
        pi = next_pi;
        ++ti;
      } else if (star_p != std::string_view::npos) {
        pi = star_p + 1;
        ti = ++star_t;
      } else {
        return false;
      }
    } else if (pi < pattern.size() && pattern[pi] == text[ti]) {
      ++pi;
      ++ti;
    } else if (star_p != std::string_view::npos) {
      pi = star_p + 1;
      ti = ++star_t;
    } else {
      return false;
    }
  }
  while (pi < pattern.size() && pattern[pi] == '*') ++pi;
  return pi == pattern.size();
}

std::string FormatGlobPath(const std::filesystem::path& p, bool strip_dot) {
  std::string s = PathText(p);
  if (strip_dot && s.size() >= 2 && s[0] == '.' && (s[1] == '/' || s[1] == '\\')) s.erase(0, 2);
  return s;
}

bool IsNotFoundError(const std::error_code& ec) {
  return ec == std::errc::no_such_file_or_directory || ec == std::errc::not_a_directory;
}

// Nothing there is not an error.
void CheckFsStatus(const std::filesystem::path& p, const std::error_code& ec) {
  if (ec && !IsNotFoundError(ec)) throw FileError(ec, PathText(p));
}

void WalkGlob(const std::filesystem::path& start_dir, size_t start_seg, const std::vector<std::string>& segs,
              bool strip_dot, const std::function<void()>& check_cancel, std::vector<std::string>& out,
              size_t* visited_dirs) {
  struct GlobFrame {
    std::filesystem::path dir;
    size_t seg_idx = 0;
  };
  struct VisitKey {
    std::string dir;
    size_t seg_idx;
    bool operator==(const VisitKey&) const = default;
  };
  struct VisitHash {
    size_t operator()(const VisitKey& k) const noexcept {
      return std::hash<std::string>{}(k.dir) ^ (std::hash<size_t>{}(k.seg_idx) * 0x9e3779b97f4a7c15ULL);
    }
  };

  size_t steps = 0;
  auto step = [&] {
    ++steps;
    if (check_cancel && (steps == 1 || (steps & 255) == 0)) check_cancel();
  };

  std::unordered_set<std::string> seen_matches;
  auto add_match = [&](std::string matched) {
    if (seen_matches.insert(matched).second) out.push_back(std::move(matched));
  };

  std::unordered_set<VisitKey, VisitHash> visited;
  std::vector<GlobFrame> stack;
  auto push = [&](std::filesystem::path dir, size_t seg_idx) {
    while (seg_idx + 1 < segs.size() && segs[seg_idx] == "**" && segs[seg_idx + 1] == "**") ++seg_idx;
    if (visited.insert({PathText(dir), seg_idx}).second) stack.push_back({std::move(dir), seg_idx});
  };
  push(start_dir, start_seg);

  while (!stack.empty()) {
    GlobFrame frame = std::move(stack.back());
    stack.pop_back();
    const size_t seg_idx = frame.seg_idx;
    if (seg_idx >= segs.size()) continue;
    step();

    if (segs[seg_idx] == "**") {
      const bool terminal = (seg_idx + 1 == segs.size());
      if (!terminal) push(frame.dir, seg_idx + 1);

      std::error_code ec;
      if (visited_dirs) ++*visited_dirs;
      auto it = std::filesystem::directory_iterator(frame.dir, ec);
      if (ec) throw FileError(ec, PathText(frame.dir));
      for (; !ec && it != std::filesystem::directory_iterator(); it.increment(ec)) {
        step();
        const auto entry_path = it->path();
        std::error_code sym_ec;
        const auto sym_st = std::filesystem::symlink_status(entry_path, sym_ec);
        CheckFsStatus(entry_path, sym_ec);
        if (sym_ec) continue;
        if (std::filesystem::is_symlink(sym_st)) {
          if (terminal) {
            std::error_code target_ec;
            const auto target_st = std::filesystem::status(entry_path, target_ec);
            CheckFsStatus(entry_path, target_ec);
            if (!target_ec && std::filesystem::is_regular_file(target_st)) {
              add_match(FormatGlobPath(entry_path, strip_dot));
            }
          }
          continue;  // Never descend into symlinked directories on **
        }
        if (std::filesystem::is_directory(sym_st)) {
          push(entry_path, seg_idx);
        } else if (terminal && std::filesystem::is_regular_file(sym_st)) {
          add_match(FormatGlobPath(entry_path, strip_dot));
        }
      }
      if (ec) throw FileError(ec, PathText(frame.dir));
      continue;
    }

    const std::string& seg = segs[seg_idx];
    const bool last = (seg_idx + 1 == segs.size());
    if (!HasGlob(seg)) {
      const auto child = frame.dir / PathFromText(seg);
      std::error_code st_ec;
      const auto st = std::filesystem::status(child, st_ec);
      CheckFsStatus(child, st_ec);
      if (st_ec) continue;
      if (last) {
        if (std::filesystem::is_regular_file(st)) add_match(FormatGlobPath(child, strip_dot));
      } else if (std::filesystem::is_directory(st)) {
        push(child, seg_idx + 1);
      }
      continue;
    }

    std::error_code ec;
    if (visited_dirs) ++*visited_dirs;
    auto it = std::filesystem::directory_iterator(frame.dir, ec);
    if (ec) throw FileError(ec, PathText(frame.dir));
    for (; !ec && it != std::filesystem::directory_iterator(); it.increment(ec)) {
      step();
      const auto entry_path = it->path();
      const std::string name = PathText(entry_path.filename());
      if (!GlobSegmentMatch(seg, name)) continue;
      std::error_code st_ec;
      const auto st = std::filesystem::status(entry_path, st_ec);
      CheckFsStatus(entry_path, st_ec);
      if (st_ec) continue;
      if (last) {
        if (std::filesystem::is_regular_file(st)) add_match(FormatGlobPath(entry_path, strip_dot));
      } else if (std::filesystem::is_directory(st)) {
        push(entry_path, seg_idx + 1);
      }
    }
    if (ec) throw FileError(ec, PathText(frame.dir));
  }
}

}  // namespace

std::vector<std::string> CatalogAccess::ExpandFilePath(const std::string& path, std::string_view format,
                                                       const std::function<void()>& check_cancel,
                                                       size_t* visited_dirs) {
  const auto label = FileFormatLabel(format);
  const auto extension = "." + std::string(format);
  if (path.empty()) throw EngineError(ErrorCode::Invalid, label + " path cannot be empty");
  if (path.find('\0') != std::string::npos) throw EngineError(ErrorCode::Invalid, label + " path contains null byte");
  if (check_cancel) check_cancel();
  std::error_code ec;
  const auto p = PathFromText(path);
  const auto p_st = std::filesystem::status(p, ec);
  CheckFsStatus(p, ec);
  if (!ec && std::filesystem::is_directory(p_st)) {
    std::vector<std::string> files;
    size_t entries = 0;
    if (visited_dirs) ++*visited_dirs;
    auto it = std::filesystem::directory_iterator(p, ec);
    if (ec) throw FileError(ec, path);
    for (; !ec && it != std::filesystem::directory_iterator(); it.increment(ec)) {
      ++entries;
      if (check_cancel && (entries & 255) == 0) check_cancel();
      const auto entry_path = it->path();
      std::error_code entry_ec;
      const auto entry_st = std::filesystem::status(entry_path, entry_ec);
      CheckFsStatus(entry_path, entry_ec);
      if (!entry_ec && std::filesystem::is_regular_file(entry_st) && entry_path.extension() == extension) {
        files.push_back(PathText(entry_path));
      }
    }
    if (ec) throw FileError(ec, path);
    if (files.empty())
      throw FileError(std::errc::no_such_file_or_directory, label + " directory contains no " + extension + " files", path);
    std::sort(files.begin(), files.end());
    return files;
  }
  if (!HasGlob(path) || (!ec && std::filesystem::is_regular_file(p_st))) return {path};

  std::vector<std::string> segs;
  for (const auto& part : p.relative_path()) {
    std::string text = PathText(part);
    if (!text.empty()) segs.push_back(std::move(text));
  }
  size_t first_glob = 0;
  while (first_glob < segs.size() && !HasGlob(segs[first_glob])) ++first_glob;

  std::filesystem::path start_dir = p.root_path();
  for (size_t i = 0; i < first_glob; ++i) start_dir /= PathFromText(segs[i]);
  const bool strip_dot = start_dir.empty();
  if (strip_dot) start_dir = ".";

  std::vector<std::string> matches;
  std::error_code start_ec;
  const auto start_st = std::filesystem::status(start_dir, start_ec);
  CheckFsStatus(start_dir, start_ec);
  if (!start_ec && std::filesystem::is_directory(start_st)) {
    WalkGlob(start_dir, first_glob, segs, strip_dot, check_cancel, matches, visited_dirs);
  }
  std::sort(matches.begin(), matches.end());
  if (matches.empty())
    throw FileError(std::errc::no_such_file_or_directory, "no files matched " + label + " pattern", path);
  return matches;
}

}  // namespace quixote::detail
