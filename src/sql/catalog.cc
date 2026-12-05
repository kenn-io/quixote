// SPDX-License-Identifier: MIT
#include "sql/catalog.h"

#include <atomic>
#include "quixote/error.h"
#include "path_text.h"
#include "runtime.h"
#include <algorithm>
#include <filesystem>
#include <iterator>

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
  static const DatabaseCatalog::Version empty = std::make_shared<const DatabaseCatalog::Entries>();
  return empty;
}
}  // namespace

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

std::vector<CatalogEntry> DatabaseCatalog::List(const Version& version) const {
  std::vector<CatalogEntry> out;
  out.reserve(version->size());
  for (const auto& [_, obj] : *version) out.push_back({obj.catalog, obj.schema, obj.name, obj.kind(), obj.table_schema()});
  return out;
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

DatabaseCatalog::Version DatabaseCatalog::Remove(std::string_view schema, std::string_view name,
                                                 std::optional<CatalogObjectKind> expected_kind) {
  const auto key = MakeKey(schema, name);
  std::lock_guard lock(mutex_);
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
                                               const SharedCatalogPayload& payload) const {
  if (name.empty()) throw EngineError(ErrorCode::Invalid, "table or view name must be nonempty");
  if (schema.empty()) schema = default_schema_;
  auto next = std::make_shared<Entries>(*base);
  auto key = MakeKey(schema, name);
  next->insert_or_assign(std::move(key), StoredCatalogObject{default_catalog_, std::move(schema), std::move(name), payload});
  return next;
}

DatabaseCatalog::Version DatabaseCatalog::Without(const Version& base, std::string_view name,
                                                  std::optional<CatalogObjectKind> expected_kind) const {
  const auto key = MakeKey(default_schema_, name);
  auto it = base->find(key);
  if (it == base->end()) return base;
  if (expected_kind && it->second.kind() != *expected_kind) {
    throw EngineError(ErrorCode::Invalid,
        std::string("catalog object ") + std::string(name) + " is not a " +
        (*expected_kind == CatalogObjectKind::View ? "view" : "table"));
  }
  auto next = std::make_shared<Entries>(*base);
  next->erase(key);
  return next;
}

DatabaseCatalog::Version DatabaseCatalog::TakeAll() noexcept {
  std::lock_guard lock(mutex_);
  return std::exchange(entries_, EmptyVersion());
}

DatabaseCatalog::IngestStatus DatabaseCatalog::IngestTable(std::string schema, std::string name,
                                                           Table data, IngestMode mode,
                                                           const std::function<bool()>& cancelled,
                                                           Version* retired) {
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
  const auto& lhs = existing->table.schema();
  const auto& rhs = data.schema();
  if (lhs.fields.size() != rhs.fields.size()) return IngestStatus::SchemaMismatch;
  Schema merged = lhs;
  for (size_t i = 0; i < lhs.fields.size(); ++i) {
    // The stored batches keep their schema, so nullable data cannot join a non-null column.
    if (lhs.fields[i].name != rhs.fields[i].name || lhs.fields[i].type != rhs.fields[i].type ||
        (rhs.fields[i].nullable && !lhs.fields[i].nullable))
      return IngestStatus::SchemaMismatch;
  }
  std::vector<Batch> combined;
  combined.reserve(existing->table.batches().size() + data.batches().size());
  for (const auto& b : existing->table.batches()) combined.push_back(b);
  for (const auto& b : data.batches()) combined.push_back(b);
  return publish(Table::FromBatches(std::move(merged), std::move(combined)));
}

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

std::vector<CatalogEntry> DatabaseCatalog::List() const { return List(Current()); }

void DatabaseCatalog::Clear() { (void)TakeAll(); }

std::optional<StoredCatalogObject> CatalogSnapshot::FindTemp(std::string_view name) const {
  return temp_catalog->Find(temp, temp_catalog->default_schema(), name);
}

std::optional<StoredCatalogObject> CatalogSnapshot::FindMain(std::string_view schema, std::string_view name) const {
  return main_catalog->Find(main, schema, name);
}

std::vector<CatalogEntry> CatalogSnapshot::List() const {
  auto out = main_catalog->List(main);
  auto temps = temp_catalog->List(temp);
  out.insert(out.end(), std::make_move_iterator(temps.begin()), std::make_move_iterator(temps.end()));
  return out;
}

SessionCatalog::SessionCatalog(std::shared_ptr<DatabaseCatalog> shared_database)
    : database(std::move(shared_database)),
      temp(std::make_shared<DatabaseCatalog>("quixote", "temp")),
      owns_database_(!database) {
  if (owns_database_) database = std::make_shared<DatabaseCatalog>("quixote", "main");
}

CatalogSnapshot SessionCatalog::Snapshot() const {
  std::lock_guard lock(admission_);
  return {temp, database, temp->Current(), database->Current()};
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
  if (cancelled && cancelled()) throw EngineError(ErrorCode::Cancelled, "statement was cancelled");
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
                                                    const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version retired;  // released after the session lock: its foreign data may re-enter
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  return target.IngestTable(std::move(schema), std::move(name), std::move(data), mode, cancelled, &retired);
}

DatabaseCatalog::RewriteStatus SessionCatalog::Rewrite(DatabaseCatalog& target, std::string_view schema,
                                                      std::string_view name, uint64_t expected_version,
                                                      Table replacement, const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version retired;  // released after the session lock: its foreign data may re-enter
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  return target.RewriteTable(schema, name, expected_version, std::move(replacement), cancelled, &retired);
}

void SessionCatalog::Register(bool temporary, std::string name, SharedCatalogPayload payload) {
  DatabaseCatalog::Version previous_temp, previous_main;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  std::scoped_lock both(temp->mutex_, database->mutex_);
  DatabaseCatalog::Version next_temp, next_main;
  if (temporary) {
    // A shared main schema belongs to other sessions too; there the temporary name shadows it.
    next_main = owns_database_ ? database->Without(database->entries_, name, std::nullopt) : database->entries_;
    next_temp = temp->With(temp->entries_, temp->default_schema(), std::move(name), payload);
  } else {
    next_temp = temp->Without(temp->entries_, name, std::nullopt);
    next_main = database->With(database->entries_, database->default_schema(), std::move(name), payload);
  }
  previous_temp = std::exchange(temp->entries_, std::move(next_temp));
  previous_main = std::exchange(database->entries_, std::move(next_main));
}

bool SessionCatalog::DropVisible(std::string_view schema, std::string_view name, CatalogObjectKind kind,
                                 const std::function<bool()>& cancelled) {
  DatabaseCatalog::Version previous;
  std::lock_guard admission(admission_);
  if (closed_) throw EngineError(ErrorCode::Invalid, "session is closed");
  if (cancelled && cancelled()) throw EngineError(ErrorCode::Cancelled, "statement was cancelled");
  const auto folded = FoldAscii(schema);
  const bool use_temp = folded == "temp" || (folded.empty() && temp->Lookup(temp->default_schema(), name));
  previous = use_temp ? temp->Remove(temp->default_schema(), name, kind)
                      : database->Remove(database->default_schema(), name, kind);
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

void SessionCatalog::Close() noexcept {
  DatabaseCatalog::Version temp_entries, main_entries;
  std::lock_guard lock(admission_);
  closed_ = true;
  temp_entries = temp->TakeAll();
  if (owns_database_) main_entries = database->TakeAll();
}

ParquetSqlHooks SessionCatalog::GetParquetHooks() {
  std::lock_guard lock(hooks_mutex_);
  return parquet_hooks_;
}

void SessionCatalog::SetParquetHooks(ParquetSqlHooks hooks) {
  std::lock_guard lock(hooks_mutex_);
  parquet_hooks_ = std::move(hooks);
}

std::vector<std::string> CatalogAccess::ExpandParquetPath(const std::string& path) {
  std::error_code ec;
  const auto p = PathFromText(path);
  if (std::filesystem::is_directory(p, ec)) {
    std::vector<std::string> files;
    for (const auto& entry : std::filesystem::directory_iterator(p, ec)) {
      if (ec) throw EngineError(ErrorCode::IO, "failed to read Parquet directory: " + path);
      if (entry.is_regular_file(ec) && entry.path().extension() == ".parquet")
        files.push_back(PathText(entry.path()));
    }
    if (files.empty())
      throw EngineError(ErrorCode::Invalid, "Parquet directory contains no .parquet files: " + path);
    std::sort(files.begin(), files.end());
    return files;
  }
  return {path};
}

}  // namespace quixote::detail
