// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <version>
#ifdef __cpp_lib_jthread
#include <stop_token>
#endif

#include "quixote/export.h"
#include "quixote/memory.h"

namespace quixote {
class Table;
class Query;
class BatchSource;
class FunctionEvaluator;
class Type;
struct ScanRequest;
struct Schema;
struct ExecutionOptions;
struct CatalogEntry;
struct SqlExecutionResult;
namespace detail {
struct RuntimeState;
struct SessionState;
struct RuntimeAccess;
struct CatalogAccess;
}
struct RuntimeOptions {
  std::size_t cpu_threads = 1;
  std::size_t io_threads = 1;
  uint64_t memory_limit = 512 * 1024 * 1024;
  std::filesystem::path spill_directory{};
  uint64_t max_spill_bytes = 0;
  // The most memory to keep between queries, instead of giving it back to the
  // system at once. Zero keeps none. By default a quarter of memory_limit and
  // at most 8 GiB, or none if memory_limit is below 8 GiB. It goes back when a
  // query or its result needs the room, and after about two seconds without use.
  // Only what fits within memory_limit beside used and held memory is kept.
  // Linux with 4 KiB pages only so far. Elsewhere nothing is kept.
  std::optional<uint64_t> kept_memory_limit{};

  // Host-aware defaults: all available process CPUs (respecting affinity and
  // cgroup limits), min(cpu_threads, 8) I/O threads, and 80% of physical/cgroup
  // memory (falling back to 512 MiB if host memory cannot be detected).
  QUIXOTE_EXPORT static RuntimeOptions HostDefaults();
  QUIXOTE_EXPORT static std::size_t DefaultIoThreads(std::size_t cpu_threads) noexcept;
  QUIXOTE_EXPORT static uint64_t DefaultQueryMemoryLimit(uint64_t runtime_memory_limit) noexcept;
  QUIXOTE_EXPORT static uint64_t DefaultKeptMemoryLimit(uint64_t runtime_memory_limit) noexcept;
};

class QUIXOTE_EXPORT Runtime {
 public:
  static std::shared_ptr<Runtime> Make(RuntimeOptions options = {});
  ~Runtime();
  Runtime(const Runtime&) = delete;
  Runtime& operator=(const Runtime&) = delete;
  void Close();
  MemoryStats stats() const;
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
  uint64_t query_memory_limit() const noexcept;
  Query FromTable(Table table) const;
  Query FromSource(std::shared_ptr<BatchSource> source) const;
  // A table that can be read again and again. Each execution calls `open` at most
  // once, on an I/O worker, and reads the new source it returns; planning never
  // calls it. Executions can call it at the same time. The query applies its own
  // filters to every row. `open` lives as long as the queries made from it.
  Query FromSource(Schema schema,
                   std::function<std::shared_ptr<BatchSource>(const ScanRequest&)> open) const;
  void RegisterTable(std::string name, Table table);
  void RegisterQuery(std::string name, Query query);
  // Declares that no two rows of a registered table share values in `columns`
  // and that none of those values is null. The declaration is not checked: a
  // query over a table that breaks it can return wrong results. It lasts until
  // the name is registered again or the table is modified.
  void DeclarePrimaryKey(std::string_view table, const std::vector<std::string>& columns);
  bool Unregister(std::string_view name);
  // Lets SQL read tables as `name.schema.table` without registering each of them.
  // Planning a statement calls `resolve` once for each such table, on the thread
  // that plans it and without a lock. It returns a query of this session, or nothing
  // if there is no such table. Several threads can call it at once. Cancel() and Close()
  // do not interrupt it. The statement fails with ErrorCode::Cancelled when it returns.
  // Names that differ only in ASCII case are one name, and `resolve` gets
  // one of the spellings. Registering a name again replaces its function. "quixote" is
  // the session's own catalog. The session keeps the function, so it must not own the
  // session.
  void RegisterCatalog(std::string name, std::function<std::optional<Query>(std::string_view schema,
                                                                            std::string_view table)> resolve);
#ifdef __cpp_lib_jthread
  // The same for a function that waits, for a server for example. Cancel() and Close() request a stop, so
  // that it can give up. All lookups of a statement get one token. The next statement gets another.
  // A std::stop_callback runs on the thread that cancels. It must not wait, use the session, or throw: an
  // exception there ends the process. It must not take a lock that is held while the session is called.
  void RegisterCatalog(std::string name,
                       std::function<std::optional<Query>(std::string_view schema, std::string_view table,
                                                          std::stop_token stop)> resolve);
#endif
  // Returns whether there was such a catalog. Queries already planned keep working, and
  // a statement that runs meanwhile can still call the function.
  bool UnregisterCatalog(std::string_view name);
  // EXPERIMENTAL: this can still change. Lets SQL call `name(...)` in a SELECT list. Each
  // execution calls `open` on an I/O thread before the first rows, at least once for each
  // call that runs. A call does not run if there are no rows or nobody reads its result, and
  // equal calls in one SELECT list are one call. `open` returns a new evaluator each time.
  // Executions can call it at the same time. Planning never calls it.
  // The answer must depend on the arguments alone: a call can be repeated, left out, or made
  // for a row that the query drops later. Names that differ only in ASCII case are one name.
  // Registering a name again replaces the function. The name of a built-in function is an
  // error, so give yours a prefix: a later release can add a built-in with a plain name. The
  // session keeps `open`, so it must not own the session.
  void RegisterFunction(std::string name, std::vector<Type> arguments, Type result,
                        std::function<std::shared_ptr<FunctionEvaluator>()> open);
  // Returns whether there was such a function. Queries already planned keep working.
  bool UnregisterFunction(std::string_view name);
  std::vector<CatalogEntry> ListTables() const;
  Schema GetTableSchema(std::string_view name) const;
  Query Sql(std::string_view statement, const std::map<std::string, Query>& tables = {}) const;
  SqlExecutionResult Execute(std::string_view script, const std::map<std::string, Query>& tables = {});
  SqlExecutionResult Execute(std::string_view script, const std::map<std::string, Query>& tables,
                             ExecutionOptions options);
 private:
  friend struct detail::RuntimeAccess;
  friend struct detail::CatalogAccess;
  Session(std::shared_ptr<Runtime> runtime, std::shared_ptr<detail::SessionState> state);
  std::shared_ptr<Runtime> runtime_;
  std::shared_ptr<detail::SessionState> state_;
};
}  // namespace quixote
