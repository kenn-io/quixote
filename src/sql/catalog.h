// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <deque>
#include <functional>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <variant>
#include <vector>

#include "file_scan_options.h"
#include "held_bytes.h"
#include "quixote/sql.h"
#include "quixote/value.h"
#include "sink.h"
#include "table_function.h"

namespace quixote::detail {
class ActiveStatement;
struct HostAggregate;
struct HostFunction;
struct HostTableFunction;
struct UnreadColumn;
class ScanPlan;

// A registered in-memory table scanned through a ScanPlan (for example, keeping Arrow text/binary dictionaries),
// materialized through the engine on demand when DML mutates it.
struct RegisteredScan {
  Schema schema;
  std::shared_ptr<ScanPlan> plan;
  uint64_t rows = 0;
};

std::string FoldAscii(std::string_view text);
// Whether an optional component reads and writes files of this format, by its lower-case name.
bool KnownFileFormat(std::string_view format);
// Display name of a lower-case format name: "parquet" -> "Parquet".
std::string FileFormatLabel(std::string_view format);

// What a file format has read of files to plan a statement, for later ones that read the same files. Only the format knows what is
// inside, and says in `held` how many bytes it takes. It can grow while statements use it. It holds no file open.
struct OpenedFiles {
  virtual ~OpenedFiles() = default;
  const std::shared_ptr<HeldBytes> held = std::make_shared<HeldBytes>();
};
// The same of all files that a session has read lately.
struct KeptFiles {
  using Key = std::tuple<std::string, std::vector<std::string>, FileScanOptions>;  // The format, and the files in their order.
  struct Entry {
    std::shared_ptr<const OpenedFiles> files;
    std::map<Key, std::list<Entry>::iterator, std::less<>>::iterator place;
  };
  std::list<Entry> entries;  // The one that was used last comes first.
  std::map<Key, std::list<Entry>::iterator, std::less<>> places;
  const std::shared_ptr<HeldBytes::Sum> bytes = std::make_shared<HeldBytes::Sum>(0);  // Of all entries.
};

// Options parsed from SQL COPY ... TO ... (...).
struct CopyWriteOptions {
  std::string_view compression;
  std::optional<int> compression_level;
  bool overwrite = true;
  std::vector<std::string> bloom_filter_columns;
  std::optional<double> bloom_filter_false_positive_ratio;
  std::optional<uint32_t> bloom_filter_max_bytes;
};

// SQL access to one file format: read_<format>(...), COPY ... (FORMAT <format>)
// and registered file tables. Optional components install them per session.
struct FileFormatSqlHooks {
  std::function<Query(const Session&, const std::vector<std::string>&, const FileScanOptions&)> scan;
  std::function<Schema(const Session&, const std::vector<std::string>&)> inspect;
  std::function<SinkExecution(const Query&, const std::string&, const CopyWriteOptions&,
                              ExecutionOptions, const std::function<bool()>& cancelled)>
      write;
};

// The most bytes of a batch that joins small ones when rows are appended to a table. Tests lower it on their thread.
inline thread_local uint64_t joined_batch_bytes = 1 << 20;

struct TableCatalogEntry {
  Table table;
  // The columns that the Arrow data had besides, or null. The table cannot be changed then.
  std::shared_ptr<const std::vector<UnreadColumn>> unread = {};
  // Optional registered scan (for example, keeping Arrow text/binary dictionaries), or null.
  // When set, `table` is empty with the same schema and materialized on demand for DML.
  std::shared_ptr<const RegisteredScan> scan = {};
};

struct FileCatalogEntry {
  std::string format;  // Lower-case format name, such as "parquet".
  std::vector<std::string> paths;
  Schema schema;
  // The columns that the files had besides, or null.
  std::shared_ptr<const std::vector<UnreadColumn>> unread = {};
};

struct ViewCatalogEntry {
  std::string sql;
  std::vector<std::string> column_aliases;
  Schema schema;
};

// A Query registered by one session. Only that session's temporary catalog stores it:
// a Query keeps its session alive, so a shared database never holds one.
struct QueryCatalogEntry {
  Query query;
};

using SharedCatalogPayload = std::variant<TableCatalogEntry, FileCatalogEntry, ViewCatalogEntry, QueryCatalogEntry>;

// A fresh, process-wide catalog object version.
uint64_t NextCatalogVersion() noexcept;

inline const Schema& SchemaOf(const SharedCatalogPayload& payload) noexcept {
  if (const auto* t = std::get_if<TableCatalogEntry>(&payload)) return t->table.schema();
  if (const auto* p = std::get_if<FileCatalogEntry>(&payload)) return p->schema;
  if (const auto* q = std::get_if<QueryCatalogEntry>(&payload)) return q->query.schema();
  return std::get<ViewCatalogEntry>(payload).schema;
}

struct StoredCatalogObject {
  std::string catalog;
  std::string schema;
  std::string name;
  SharedCatalogPayload payload;
  // Changes whenever the object is published again, so a rewrite can tell that the
  // object it read is still current (even an empty table replaced by another).
  uint64_t version = NextCatalogVersion();
  // Columns the user declared to be the table's primary key: no two rows share
  // their values and none is null. Nothing checks this; the planner relies on it.
  // Publishing the name again drops it, and so does rewriting the table's rows,
  // as INSERT, UPDATE and DELETE do.
  std::vector<std::string> primary_key;

  CatalogObjectKind kind() const noexcept {
    return std::holds_alternative<ViewCatalogEntry>(payload) ? CatalogObjectKind::View : CatalogObjectKind::Table;
  }
  const Schema& table_schema() const noexcept { return SchemaOf(payload); }
};

// The columns of `schema` that a declared primary key names, spelled as there. Throws Invalid for a key without
// columns, and for one that is unknown, ambiguous or listed twice.
std::vector<std::string> ResolvePrimaryKey(std::string_view table, const Schema& schema, const std::vector<std::string>& columns);

// Catalog of named tables and views, safe to share across ADBC connections on one
// Database. A shared instance never stores QueryCatalogEntry (see above).
//
// Entries are immutable versions: readers take the current version (a pointer copy)
// and writers publish a modified copy. Mutations return the version they replaced, so
// callers can release it, and the objects it alone holds, after their own locks.
class DatabaseCatalog {
 public:
  using Key = std::pair<std::string, std::string>;  // (folded_schema, folded_name)
  using Entries = std::map<Key, StoredCatalogObject>;
  using Version = std::shared_ptr<const Entries>;

  explicit DatabaseCatalog(std::string default_catalog = "quixote", std::string default_schema = "main");

  const std::string& default_catalog() const noexcept { return default_catalog_; }
  const std::string& default_schema() const noexcept { return default_schema_; }

  Version Current() const;
  std::optional<StoredCatalogObject> Find(const Version& version, std::string_view schema, std::string_view name) const;

  Version Replace(std::string schema, std::string name, SharedCatalogPayload payload, bool replace);
  // Publishes the object again with `columns` as its declared primary key. Returns
  // null when the name is absent; throws Invalid for a view or an unknown column,
  // or Cancelled when `cancelled()` is true under the catalog lock.
  Version DeclarePrimaryKey(std::string_view schema, std::string_view name, const std::vector<std::string>& columns,
                            const std::function<bool()>& cancelled = {});
  // Returns null when nothing matched; throws Invalid when the object has another kind,
  // or Cancelled when `cancelled()` is true under the catalog lock.
  Version Remove(std::string_view schema, std::string_view name, std::optional<CatalogObjectKind> expected_kind = {},
                 const std::function<bool()>& cancelled = {});
  // Publishes an empty version without allocating.
  Version TakeAll() noexcept;

  // Atomic ingest modes for ADBC bulk ingestion.
  enum class IngestMode : uint8_t { Create, Append, Replace, CreateAppend };
  enum class IngestStatus : uint8_t { Ok, NotFound, AlreadyExists, SchemaMismatch, Cancelled };
  // A table with new rows at its end, made from one version of it before any lock was taken.
  struct Appended {
    uint64_t version;
    Table table;
  };
  // `retired`, when given, receives the replaced version so the caller can release it
  // (and any foreign data it holds) after its own locks. An append needs exactly the schema
  // of the table. `rows`, when given, is `data` with that schema; a new table takes `data`.
  // `appended` is the table with these rows, made from one version of it, and counts only
  // while the table still has that version.
  IngestStatus IngestTable(std::string schema, std::string name, Table data, IngestMode mode,
                           const std::function<bool()>& cancelled = {}, Version* retired = nullptr,
                           const Appended* appended = nullptr, const Table* rows = nullptr);

  // Replaces a table only while it is still `expected_version`, the version an UPDATE
  // or DELETE read; a concurrent change makes the rewrite fail instead of being lost.
  enum class RewriteStatus : uint8_t { Ok, Changed, Cancelled };
  RewriteStatus RewriteTable(std::string_view schema, std::string_view name, uint64_t expected_version,
                             Table replacement, const std::function<bool()>& cancelled = {},
                             Version* retired = nullptr);

  // Convenience forms for callers that hold no other lock.
  void Put(std::string schema, std::string name, SharedCatalogPayload payload, bool replace = true);
  bool Drop(std::string_view schema, std::string_view name, std::optional<CatalogObjectKind> expected_kind = {});
  std::optional<StoredCatalogObject> Lookup(std::string_view schema, std::string_view name) const;

 private:
  friend class SessionCatalog;
  Key MakeKey(std::string_view schema, std::string_view name) const;
  // Pure builders: a new version derived from `base`; nothing is published.
  Version With(const Version& base, std::string schema, std::string name, const SharedCatalogPayload& payload,
               std::vector<std::string> primary_key = {}) const;
  Version Without(const Version& base, std::string_view name) const;
  std::string default_catalog_;
  std::string default_schema_;
  mutable std::mutex mutex_;
  Version entries_;
};

// One registered host catalog, preserving the display casing given to Session::RegisterCatalog.
struct RegisteredCatalog {
  std::string name;
  std::shared_ptr<Catalog> catalog;
};

// The catalogs that the host provides (Session::RegisterCatalog), by case-folded name. Null stands for none.
using HostCatalogs = std::map<std::string, std::shared_ptr<const RegisteredCatalog>>;

// By case-folded name. Null stands for none.
using HostFunctions = std::map<std::string, std::shared_ptr<const HostFunction>>;
using HostTableFunctions = std::map<std::string, std::shared_ptr<const HostTableFunction>>;
using HostAggregates = std::map<std::string, std::shared_ptr<const HostAggregate>>;
using EnabledFormats = std::vector<std::string>;

// What the host has answered to one statement: a table of one of its catalogs, by case-folded catalog, schema and table,
// or a call of a table function, by "", "", its case-folded name and its arguments. In CatalogRead below, the catalog is
// "", and a version of a table counts as an argument. References to one table must read one query, and so must calls
// with the same values.
using HostName = std::array<std::string, 3>;
struct HostAnswer {
  TableFunctionArguments arguments;
  StoredCatalogObject table;
};
using HostTables = std::map<HostName, std::deque<HostAnswer>>;

// A catalog of the host that a statement reads.
struct CatalogRead {
  std::shared_ptr<Catalog> catalog;
  std::shared_ptr<CatalogTransaction> transaction = {};  // What Catalog::BeginStatement() has returned. Can be nothing.
  bool beginning = true;
  bool listing = false;
  HostTables tables = {};
};
// What a statement shares with those that the host plans on its thread and session to find an answer, such as the
// SQL of a view. All of them together read one moment.
struct StatementReads {
  int64_t time_us;
  // What is registered when each of the statements that are being planned now starts, the one around all others first.
  std::list<std::shared_ptr<const HostCatalogs>> hosts = {};
  std::list<CatalogRead> catalogs = {};
};

std::shared_ptr<const RegisteredCatalog> FindHostEntry(const std::shared_ptr<const HostCatalogs>& hosts,
                                                       std::string_view catalog);
std::shared_ptr<Catalog> FindHost(const std::shared_ptr<const HostCatalogs>& hosts, std::string_view catalog);

// One consistent view of a session's temporary and main schemas, its host functions and
// its host catalogs, taken once per statement so every table reference in it reads the same
// versions.
struct CatalogSnapshot {
  std::shared_ptr<const DatabaseCatalog> temp_catalog, main_catalog;
  DatabaseCatalog::Version temp, main;
  std::shared_ptr<const HostCatalogs> hosts;
  std::shared_ptr<const HostFunctions> functions;
  std::shared_ptr<const HostTableFunctions> table_functions;
  std::shared_ptr<const HostAggregates> aggregates;
  std::shared_ptr<const EnabledFormats> enabled_formats;
  bool only_listed = false;  // Asks no catalog of the host, also none that a statement around this one reads.
  std::shared_ptr<const RegisteredCatalog> FindHostEntry(std::string_view catalog) const;
  std::shared_ptr<Catalog> FindHost(std::string_view catalog) const;
  std::optional<StoredCatalogObject> FindTemp(std::string_view name) const;
  std::optional<StoredCatalogObject> FindMain(std::string_view schema, std::string_view name) const;
};

// Per-session catalog container stored on SessionState: the session's temporary
// objects (including registered Query objects) and the main database, which may be
// shared with other sessions.
class SessionCatalog {
 public:
  // A null shared database gives the session its own, cleared on Close(). The memory of what
  // the catalog stores itself counts in the ledger. Without one, it only keeps what it gets.
  explicit SessionCatalog(std::shared_ptr<DatabaseCatalog> shared_database = {}, std::shared_ptr<MemoryLedger> ledger = {});
  std::shared_ptr<DatabaseCatalog> database;
  std::shared_ptr<DatabaseCatalog> temp;

  // Every mutation below holds the admission lock, fails once the session is closed,
  // builds all new versions before publishing any (so a failure changes nothing), and
  // destroys replaced, removed or rejected objects only after that lock is released
  // (their release can run foreign code that re-enters the session).

  // Creates one object in the temporary or main schema (DDL). Returns false when the
  // name exists and `existing` is Skip; throws when it exists and `existing` is Fail,
  // or throws Cancelled when `cancelled()` is true under the catalog lock.
  enum class Existing : uint8_t { Replace, Fail, Skip };
  bool PutObject(bool temporary, std::string name, SharedCatalogPayload payload, Existing existing,
                 const std::function<bool()>& cancelled = {});
  // INSERT, bulk ingest, UPDATE and DELETE publish through the session as CREATE and
  // DROP do, so a closed session cannot change a shared catalog.
  // Rows appended to a table take its schema: they may differ in which fields may be null and in metadata. A null
  // where the table allows none throws Invalid.
  DatabaseCatalog::IngestStatus Ingest(DatabaseCatalog& target, std::string schema, std::string name, Table data,
                                       DatabaseCatalog::IngestMode mode, const std::function<bool()>& cancelled = {},
                                       const std::function<Table(const RegisteredScan&)>& materialize_scan = {});
  DatabaseCatalog::RewriteStatus Rewrite(DatabaseCatalog& target, std::string_view schema, std::string_view name,
                                         uint64_t expected_version, Table replacement,
                                         const std::function<bool()>& cancelled = {});
  // Registers a name so that it reads `payload`: a temporary registration also removes
  // the name from a session-owned main schema; a main one removes the temporary object.
  // With `primary_key`, no reader sees the object without its key, and a wrong key changes nothing.
  void Register(bool temporary, std::string name, SharedCatalogPayload payload,
                const std::vector<std::string>& primary_key = {});
  // Drops the object a statement would read: schema "" checks temp first, then main.
  // A visible object of another kind fails without removing anything.
  bool DropVisible(std::string_view schema, std::string_view name, CatalogObjectKind kind,
                   const std::function<bool()>& cancelled = {});
  // Declares the primary key of a table: with no schema the temporary one if
  // present, otherwise the main one. Returns false when no such table exists.
  bool DeclarePrimaryKey(std::string_view schema, std::string_view name, const std::vector<std::string>& columns,
                         const std::function<bool()>& cancelled = {});
  // Removes the visible object: the temporary one if present, otherwise the main one.
  bool Unregister(std::string_view name);
  void RegisterHost(std::string_view name, std::shared_ptr<Catalog> catalog);
  bool UnregisterHost(std::string_view name);
  void RegisterFunction(HostFunction function);
  bool UnregisterFunction(std::string_view name);
  // A name cannot stand for a scalar and an aggregate function at once.
  void RegisterAggregate(HostAggregate aggregate);
  bool UnregisterAggregate(std::string_view name);
  std::shared_ptr<const HostAggregates> Aggregates() const;
  void RegisterTableFunction(HostTableFunction function);
  bool UnregisterTableFunction(std::string_view name);
  CatalogSnapshot Snapshot() const;
  void CheckOpen() const;
  void Close() noexcept;

  // Empty hooks when the format's component has not been enabled on this session.
  FileFormatSqlHooks GetFormatHooks(std::string_view format);
  void SetFormatHooks(std::string format, FileFormatSqlHooks hooks);

  // A cache of what statements have read of their files to plan, such as the footers of Parquet files. It has a limit for the whole
  // session, and what was not used for the longest time goes first. If a statement makes something grow beyond the limit, the next one
  // that asks for any files makes room. It does not know whether a file has changed: whoever takes something from here has to check each
  // file, for each statement.
  // It is not part of the memory limit of the runtime, so with a small one it gets less. Only tests change it, before the first statement.
  uint64_t most_kept_bytes = 64 << 20;
  std::shared_ptr<const OpenedFiles> FindOpened(const std::string& format, const std::vector<std::string>& paths, const FileScanOptions& options);
  // Null files remove what is there for the same paths.
  void KeepOpened(std::string format, std::vector<std::string> paths, const FileScanOptions& options, std::shared_ptr<const OpenedFiles> files);
  // For files that are not the same any more, unless another thread has replaced them already.
  void DropOpened(const std::string& format, const std::vector<std::string>& paths, const FileScanOptions& options, const OpenedFiles& files) noexcept;

 private:
  // Set or remove one name of what the host has registered.
  template <class Map>
  void Put(std::shared_ptr<const Map>& entries, std::string_view name, typename Map::mapped_type value,
           const std::function<void(const std::string& key)>& check = {});
  template <class Map>
  bool Remove(std::shared_ptr<const Map>& entries, std::string_view name);
  bool owns_database_;
  const std::shared_ptr<MemoryLedger> ledger_;
  mutable std::mutex admission_;
  bool closed_ = false;
  std::shared_ptr<const HostCatalogs> hosts_;
  std::shared_ptr<const HostFunctions> functions_;
  std::shared_ptr<const HostTableFunctions> table_functions_;
  std::shared_ptr<const HostAggregates> aggregates_;
  std::shared_ptr<const EnabledFormats> enabled_formats_;
  mutable std::mutex hooks_mutex_;
  std::map<std::string, FileFormatSqlHooks, std::less<>> format_hooks_;
  // What is taken out goes into `dropped`, to be released after the lock.
  void Drop(std::list<KeptFiles::Entry>::iterator entry, std::list<KeptFiles::Entry>& dropped) noexcept;
  // From the end, until the others fit.
  void DropOldest(std::list<KeptFiles::Entry>& dropped) noexcept;
  std::mutex kept_mutex_;
  std::unique_ptr<KeptFiles> kept_;  // Moving a map allocates on Windows, and Close must not.
};

// Internal access for file-format hooks, ADBC shared catalogs, and SQL planner.
struct CatalogAccess {
  static std::shared_ptr<SessionCatalog> Get(const Session& session);
  static Session MakeSession(std::shared_ptr<Runtime> runtime, uint64_t query_memory_limit,
                             std::shared_ptr<DatabaseCatalog> shared_database);
  // Same, for owners that hold a Session by pointer (Session cannot be moved).
  static std::unique_ptr<Session> NewSession(std::shared_ptr<Runtime> runtime, uint64_t query_memory_limit,
                                             std::shared_ptr<DatabaseCatalog> shared_database);
  static std::shared_ptr<SessionState> NewSessionState(const std::shared_ptr<Runtime>& runtime,
                                                       uint64_t query_memory_limit,
                                                       std::shared_ptr<DatabaseCatalog> shared_database);
  static void SetFormatHooks(Session& session, std::string format, FileFormatSqlHooks hooks);
  static void RegisterFileEntry(Session& session, std::string format, std::string name,
                                std::vector<std::string> paths, Schema schema, bool temporary = false,
                                const std::vector<std::string>& primary_key = {},
                                std::shared_ptr<const std::vector<UnreadColumn>> unread = {});
  // Session::RegisterTable and RegisterQuery with a declared key, in one step.
  static void RegisterWithKey(Session& session, std::string name, Table table, const std::vector<std::string>& primary_key,
                              std::shared_ptr<const std::vector<UnreadColumn>> unread = {},
                              std::shared_ptr<const RegisteredScan> scan = {});
  static void RegisterWithKey(Session& session, std::string name, Query query, const std::vector<std::string>& primary_key);
  // A directory expands to its sorted "*.<format>" files; any other path is kept.
  static std::vector<std::string> ExpandFilePath(const std::string& path, std::string_view format,
                                                 const std::function<void()>& check_cancel = {},
                                                 size_t* visited_dirs = nullptr);
};

}  // namespace quixote::detail

namespace quixote::sql {
// Fails unless a host can register a function by this name, for the SELECT list or for FROM.
void CheckFunctionName(const Session& session, const std::string& name);
// Fails unless SQL could call `function`, apart from its name.
void CheckTableFunction(const std::string& name, const TableFunction& function);
// Resolves the live schema of a catalog object against one snapshot (re-binding views
// so metadata agrees with query output after base table replacement).
Schema ResolveCatalogObjectSchema(const Session& session, const detail::ActiveStatement& statement, detail::CatalogSnapshot snapshot,
                                  const detail::StoredCatalogObject& obj, bool is_temp);
// The same for a list of tables, which must not ask the host. A view that reads a host catalog or a table
// function does not plan without it, so this throws, and the caller lists it with the columns from its creation.
Schema ResolveListedSchema(const Session& session, detail::CatalogSnapshot snapshot,
                           const detail::StoredCatalogObject& obj, bool is_temp);
}  // namespace quixote::sql
