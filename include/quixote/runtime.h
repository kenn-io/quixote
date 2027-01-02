// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <initializer_list>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "quixote/error.h"
#include "quixote/export.h"
#include "quixote/memory.h"
#include "quixote/value.h"

namespace quixote {
class Table;
class Query;
class Session;
class BatchSource;
class PollBatchSource;
class AggregateFunction;
class BindContext;
class Catalog;
struct TableName;
class Type;
struct ScalarFunction;
struct ScanRequest;
struct TableFunction;
struct Schema;
struct ExecutionOptions;
struct CatalogEntry;
struct FunctionInfo;
struct SqlExecutionResult;
namespace detail {
class DatabaseCatalog;
struct RuntimeState;
struct SessionState;
struct RuntimeAccess;
struct CatalogAccess;
}
struct RuntimeOptions {
  std::size_t cpu_threads = 1;
  // For local files, spilling and an OutputFile. Sources, scalar functions and files that the application reads can wait
  // for as long as they like, so each of their calls has another thread, which starts when it is needed. The functions of
  // an aggregate run on the CPU threads and must not wait.
  std::size_t io_threads = 1;
  uint64_t memory_limit = 512 * 1024 * 1024;
  std::filesystem::path spill_directory{};
  uint64_t max_spill_bytes = 0;
  // The most memory to keep between queries, instead of giving it back to the
  // system at once. Zero keeps none once the last query has ended, and up to
  // 4 MiB for each CPU thread while queries run. By default a quarter of
  // memory_limit and at most 8 GiB. It goes back when a query or its result needs the room, and
  // after about two seconds without use. While queries go on, what none of them
  // has needed for about ten seconds goes back.
  // Only what fits within memory_limit beside used and held memory is kept.
  // Linux with 4 KiB pages only so far. Elsewhere nothing is kept.
  std::optional<uint64_t> kept_memory_limit{};

  // Host-aware defaults: all available process CPUs (respecting affinity and
  // cgroup limits), min(cpu_threads, 8) I/O threads, and 80% of physical/cgroup
  // memory (falling back to 512 MiB if host memory cannot be detected). In a
  // cgroup, it leaves at least 96 MiB, or half of it if that is less.
  QUIXOTE_EXPORT static RuntimeOptions HostDefaults();
  QUIXOTE_EXPORT static std::size_t DefaultIoThreads(std::size_t cpu_threads) noexcept;
  // 15/64 of the runtime's memory. So four large queries run side by side, and small ones still find room to begin.
  QUIXOTE_EXPORT static uint64_t DefaultQueryMemoryLimit(uint64_t runtime_memory_limit) noexcept;
  QUIXOTE_EXPORT static uint64_t DefaultKeptMemoryLimit(uint64_t runtime_memory_limit) noexcept;
};

enum class ExecutionState : uint8_t {
  Queued,    // Waiting for initial memory admission before starting work.
  // Admitted to run. An unread open result stream that gave unused memory back,
  // including while waiting to get memory back to resume, stays Admitted rather
  // than returning to Queued even though its contexts do not run until memory
  // is restored.
  Admitted,
  Stopping,  // Cancelled, failed, or finishing cleanup.
};

// Point-in-time snapshot of one in-flight query execution.
// Entries in one Executions() list are read while walking active queries and
// do not represent a single simultaneous instant across all entries.
struct ExecutionInfo {
  uint64_t execution_id = 0;  // Unique within the runtime (starts at 1, never reused).
  uint64_t session_id = 0;    // Session::id() of the session that started the query.
  ExecutionState state = ExecutionState::Queued;
  // Wall-clock nanoseconds since the runtime registered this execution.
  uint64_t elapsed_ns = 0;
  // Wall-clock nanoseconds spent waiting for initial memory admission before starting work;
  // stops counting once admitted or once the execution stops waiting (does not include
  // later waits by an unread stream to get returned memory back). Goes on if a query that began with a small part
  // of its memory needs more: it is Queued again until it has all of it.
  uint64_t admission_wait_ns = 0;
  // Current working-memory budget of this execution in bytes (may grow while running when
  // no explicit per-query limit was set).
  uint64_t memory_limit = 0;
  // Working-memory bytes currently reserved for this execution in the runtime's admission
  // ledger (0 while Queued or once the reservation has been released during cleanup).
  // For an open stream that gives unused memory back while nobody reads it, this drops to
  // what the open result still holds and rises again when memory is restored.
  uint64_t reserved_bytes = 0;
  // Caller-supplied label from ExecutionOptions::tag (empty if unset).
  std::string tag{};
};

class QUIXOTE_EXPORT Runtime {
 public:
  static std::shared_ptr<Runtime> Make(RuntimeOptions options = {});
  ~Runtime();
  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;
  void Close();
  MemoryStats stats() const;
  // Returns read-only snapshots of in-flight executions on this runtime.
  // Safe to call from any thread, including while queries run or after Close().
  std::vector<ExecutionInfo> Executions() const;
  std::size_t cpu_threads() const noexcept;
  std::size_t io_threads() const noexcept;
  uint64_t memory_limit() const noexcept;
  // Zero where nothing is kept: see RuntimeOptions.
  uint64_t kept_memory_limit() const noexcept;
 private:
  friend class Session;
  friend struct detail::RuntimeAccess;
  friend struct detail::CatalogAccess;
  explicit Runtime(std::shared_ptr<detail::RuntimeState> state);
  std::shared_ptr<detail::RuntimeState> state_;
};

// EXPERIMENTAL: this can still change. An in-memory database whose ordinary tables and views
// are shared across sessions opened from it on the same runtime.
class QUIXOTE_EXPORT Database {
 public:
  static std::shared_ptr<Database> Make(std::shared_ptr<Runtime> runtime);
  ~Database();
  Database(const Database&) = delete;
  Database& operator=(const Database&) = delete;

  // Opens a session against this database's shared `main` schema.
  // Ordinary tables and views (including RegisterTable, RegisterParquet, and
  // RegisterVortex) are shared across sessions; temporary objects, registered
  // queries, host functions, external catalogs, file-format SQL hooks, and
  // Cancel()/Close() belong to one session. Sessions can outlive this handle.
  std::unique_ptr<Session> Connect(uint64_t query_memory_limit = 128 * 1024 * 1024) const;

 private:
  Database(std::shared_ptr<Runtime> runtime, std::shared_ptr<detail::DatabaseCatalog> catalog);
  std::shared_ptr<Runtime> runtime_;
  std::shared_ptr<detail::DatabaseCatalog> catalog_;
};

// EXPERIMENTAL: this can still change. What a host can say about a table that it reads itself.
struct SourceOptions {
  // About how many rows the table has, before any filter. It helps to put joins in a good order.
  // A wrong number never makes a result wrong. But a join can then keep the larger side in memory,
  // so the query gets slower or fails at its memory limit. Without one, plans assume 10,000 rows.
  std::optional<uint64_t> estimated_rows{};
  // Whether joins may tell the source the smallest and the largest key of their other side, in `min` and
  // `max` of ScanRequest::filters. If no row can match, `open` is not called at all. If the other side does
  // not fit in memory, the filter has no range, but still `nulls = None`: a NULL matches no key.
  // This shows the source values of another table: with one key, the key itself. So the application should
  // decide about it, not a library that provides the source.
  bool allow_join_bounds = false;
};

// EXPERIMENTAL: this can still change. Something in a program in Sancho that has to be written differently.
struct SanchoMistake {
  // One of three: Invalid, Type for a column or a parameter whose data do not fit the type in the program, and NotImplemented for
  // what the language has and Quixote has not yet.
  ErrorCode kind = ErrorCode::Invalid;
  // The words that are wrong: from the first character to the one before the end. Lines and columns count from 1, and columns count
  // characters. Both places are the same if something is missing there.
  std::size_t line = 1, column = 1, end_line = 1, end_column = 1;
  // Of the files that the program uses, the one that has these words, or nothing for the program itself.
  std::optional<std::string> file{};
  std::string message{};
  std::string hint{};  // What to write instead, or empty.
  // Where the program uses a function, a definition or a measure of its own.
  struct Use {
    std::string function;
    std::size_t line = 1, column = 1, end_line = 1, end_column = 1;
    std::optional<std::string> file{};
  };
  // If the words stand in the body of one of these: where that is used. If this is in the body of another one, then where that one is
  // used, and so on up to a table.
  std::vector<Use> uses{};
};

class QUIXOTE_EXPORT Session {
 public:
  explicit Session(std::shared_ptr<Runtime> runtime,
                   uint64_t query_memory_limit = 128 * 1024 * 1024);
  ~Session();
  Session(const Session&) = delete;
  Session& operator=(const Session&) = delete;
  // Cancels the queries and the statements of this session that run or are planned now. What starts later
  // is not affected.
  void Cancel() noexcept;
  void Close();
  // Unique identifier of this session within its runtime (starts at 1, never reused).
  uint64_t id() const noexcept;
  // Returns read-only snapshots of in-flight executions started by this session.
  // Safe to call from any thread, including while queries run or after Close().
  std::vector<ExecutionInfo> Executions() const;
  uint64_t query_memory_limit() const noexcept;
  // EXPERIMENTAL: this can still change. Controls whether SQL diagnostic table functions on
  // this session may read runtime-wide diagnostics (quixote_memory(), quixote_spill(),
  // runtime rows of quixote_settings(), and other sessions' executions in quixote_queries()).
  // Defaults to false; SQL cannot change this setting.
  void SetRuntimeDiagnostics(bool allow);
  bool runtime_diagnostics() const noexcept;
  Query FromTable(Table table) const;
  Query FromSource(std::shared_ptr<BatchSource> source) const;
  // EXPERIMENTAL: this overload can still change. A single-use, non-blocking, wake-driven
  // source. Parks without holding a thread while waiting for external readiness, but keeps
  // its memory reservation while parked: with default limits (a quarter of the runtime's
  // memory per query), four or five waiting queries block every other query (even
  // `SELECT 1`), so set ExecutionOptions::memory_limit low when many may wait at once.
  Query FromSource(std::shared_ptr<PollBatchSource> source) const;
  // A table that can be read again and again. Each execution calls `open` at most
  // once, on a thread that may wait, and reads the new source it returns; planning never
  // calls it. Executions can call it at the same time. The query applies its own
  // filters to every row. `open` lives as long as the queries made from it.
  Query FromSource(Schema schema,
                   std::function<std::shared_ptr<BatchSource>(const ScanRequest&)> open,
                   SourceOptions options = {}) const;
  void RegisterTable(std::string name, Table table);
  void RegisterQuery(std::string name, Query query);
  // Declares that no two rows of a registered table share values in `columns`
  // and that none of those values is null. The declaration is not checked: a
  // query over a table that breaks it can return wrong results. It lasts until
  // the name is registered again or the table is modified.
  void DeclarePrimaryKey(std::string_view table, const std::vector<std::string>& columns);
  bool Unregister(std::string_view name);
  // Lets SQL read tables as `name.schema.table` without registering each of them.
  // Planning a statement asks the catalog once for each such table. See Catalog in
  // quixote/sql.h. Names that differ only in ASCII case are one name. Registering a name
  // again replaces its catalog. "quixote" is the session's own catalog.
  void RegisterCatalog(std::string name, std::shared_ptr<Catalog> catalog);
  // The same with a function in the place of Catalog::ResolveTable.
  void RegisterCatalog(std::string name,
                       std::function<std::optional<Query>(const BindContext& context, const TableName& name)> resolve);
  // Returns whether there was such a catalog. Queries already planned keep working, and
  // a statement that runs meanwhile can still call the function.
  bool UnregisterCatalog(std::string_view name);
  // EXPERIMENTAL: this can still change. Lets SQL call `name(...)` in a SELECT list. Each
  // execution calls `function.open` before the first rows, at least once for each call that
  // runs. A call does not run if there are no rows or nobody reads its result, and equal calls
  // in one SELECT list are one call. Executions can call it at the same time. Planning never
  // calls it.
  // The answer must depend on the arguments alone: a call can be repeated, left out, or made
  // for a row that the query drops later. Names that differ only in ASCII case are one name.
  // Registering a name again replaces the function. The name of a built-in function is an
  // error, so give yours a prefix: a later release can add a built-in with a plain name. The
  // session keeps `function`, so it must not own the session.
  void RegisterFunction(std::string name, ScalarFunction function);
  // Returns whether there was such a function. Queries already planned keep working.
  bool UnregisterFunction(std::string_view name);
  // EXPERIMENTAL: this can still change. Lets SQL call `name(...)` as an aggregate, also beside built-in
  // aggregates, with FILTER, in HAVING and in ORDER BY; include quixote/aggregate_function.h and pass an
  // Aggregate<State>. Planning never calls its functions. DISTINCT, ORDER BY among the arguments and OVER are not
  // supported yet, and a grouping with such a call cannot use temporary files. The rules for names are those of
  // RegisterFunction, and a name cannot stand for a function of each kind. The session keeps `function`, so it
  // must not own the session.
  void RegisterAggregate(std::string name, AggregateFunction function);
  // Returns whether there was such a function. Queries already planned keep working.
  bool UnregisterAggregate(std::string_view name);
  // EXPERIMENTAL: this can still change. Lets SQL call `name(...)` in FROM; include
  // quixote/table_function.h. Planning a statement calls `function.bind` once for each call
  // with other arguments, on the thread that plans it and without a lock, and the returned
  // query then stands in FROM. The arguments are constants. Several threads can call it at
  // once. Cancel() and Close() cancel the token in its context and then the statement, whatever
  // it returns. The rules for names are those of RegisterFunction, but the two kinds are apart:
  // a name can stand for one function of each. The session keeps `function`, so it must not own
  // the session.
  void RegisterTableFunction(std::string name, TableFunction function);
  // Returns whether there was such a function. Queries already planned keep working, and a
  // statement that runs meanwhile can still call the function.
  bool UnregisterTableFunction(std::string_view name);
  std::vector<CatalogEntry> ListTables() const;
  // EXPERIMENTAL: this can still change. Lists built-in SQL functions and host functions
  // registered on this session, one entry per signature. Never invokes host callbacks.
  std::vector<FunctionInfo> ListFunctions() const;
  Schema GetTableSchema(std::string_view name) const;
  Query Sql(std::string_view statement, const std::map<std::string, Query>& tables = {}) const;
  // EXPERIMENTAL: this and the language can still change. The last table of a program in Sancho, a language for time
  // series and tables. Its inputs are tables that SQL finds by the same names. `params` has the values of its parameters by
  // name. One fits if the type in the program has the same value: 3 is a float, too, and 0.1 is no int. A value is never read
  // as text of the program. `files` has the texts of the files that the program uses, `use bars from "library/bars.sancho"`, under
  // these names. They are only names: Quixote opens no file.
  Query Sancho(std::string_view program, const std::map<std::string, Value>& params = {}, const std::map<std::string, Query>& tables = {},
               const std::map<std::string, std::string>& files = {}) const;
  // EXPERIMENTAL: the mistakes for which Sancho() would refuse a program, or nothing if it would not. For now it gives only
  // the first one. All other errors are thrown, as Sancho() does.
  std::vector<SanchoMistake> CheckSancho(std::string_view program, const std::map<std::string, Value>& params = {},
                                         const std::map<std::string, Query>& tables = {}, const std::map<std::string, std::string>& files = {}) const;
  SqlExecutionResult Execute(std::string_view script, const std::map<std::string, Query>& tables = {});
  SqlExecutionResult Execute(std::string_view script, const std::map<std::string, Query>& tables,
                             ExecutionOptions options);
  // The same for one statement with parameters: a value for each `?` in their order, or for `$1`, `$2` and so on. A
  // value is never read as SQL. It has the type that it says, like a column.
  Query Sql(std::string_view statement, const std::vector<Value>& params, const std::map<std::string, Query>& tables = {}) const;
  SqlExecutionResult Execute(std::string_view statement, const std::vector<Value>& params, const std::map<std::string, Query>& tables = {});
  SqlExecutionResult Execute(std::string_view statement, const std::vector<Value>& params, const std::map<std::string, Query>& tables,
                             ExecutionOptions options);
  // For values in braces.
  Query Sql(std::string_view statement, std::initializer_list<Value> params, const std::map<std::string, Query>& tables = {}) const;
  SqlExecutionResult Execute(std::string_view statement, std::initializer_list<Value> params, const std::map<std::string, Query>& tables = {});
  SqlExecutionResult Execute(std::string_view statement, std::initializer_list<Value> params, const std::map<std::string, Query>& tables,
                             ExecutionOptions options);
 private:
  friend struct detail::RuntimeAccess;
  friend struct detail::CatalogAccess;
  Session(std::shared_ptr<Runtime> runtime, std::shared_ptr<detail::SessionState> state);
  std::shared_ptr<Runtime> runtime_;
  std::shared_ptr<detail::SessionState> state_;
};
}  // namespace quixote
