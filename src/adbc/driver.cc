// SPDX-License-Identifier: MIT
// ADBC 1.1 driver over Session::Sql/Execute. Every entry point is noexcept at
// the C boundary and converts exceptions to ADBC status codes.
#include "active_statement.h"
#include "pipeline.h"
#include "adbc/internal.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <exception>
#include <limits>
#include <new>
#include <unordered_map>

#include "batch.h"
#include "cancel_token.h"
#include "decimal.h"
#include "interchange/internal.h"
#include "nanoarrow/nanoarrow.h"
#include "query.h"
#include "sancho/plan.h"
#include "quixote/adbc.h"
#include "quixote/interchange.h"
#include "quixote/sql.h"
#include "sql/ast.h"
#include "sql/catalog.h"
#include "utf8.h"

#ifdef QUIXOTE_ADBC_PARQUET
#include "quixote/parquet.h"
#endif

namespace quixote::adbc {

// --------------------------------------------------------------------------
// Errors
// --------------------------------------------------------------------------

void Fail(AdbcStatusCode code, std::string message) { throw DriverError{code, std::move(message)}; }

AdbcStatusCode StatusFromEngine(ErrorCode code) noexcept {
  switch (code) {
    case ErrorCode::Invalid: case ErrorCode::Type: return ADBC_STATUS_INVALID_ARGUMENT;
    case ErrorCode::ResourceLimit: return ADBC_STATUS_INTERNAL;
    case ErrorCode::Cancelled: return ADBC_STATUS_CANCELLED;
    case ErrorCode::NotImplemented: return ADBC_STATUS_NOT_IMPLEMENTED;
    case ErrorCode::IO: return ADBC_STATUS_IO;
    case ErrorCode::Internal: return ADBC_STATUS_INTERNAL;
  }
  return ADBC_STATUS_INTERNAL;
}

namespace {

constexpr char kOutOfMemory[] = "out of memory while reporting an ADBC error";

void ReleaseAllocatedError(AdbcError* error) {
  delete[] error->message;
  error->message = nullptr;
  error->release = nullptr;
}
void ReleaseStaticError(AdbcError* error) {
  error->message = nullptr;
  error->release = nullptr;
}

const char* SqlState(AdbcStatusCode code) {
  switch (code) {
    case ADBC_STATUS_NOT_IMPLEMENTED: return "0A000";
    case ADBC_STATUS_CANCELLED: return "57014";
    case ADBC_STATUS_INVALID_ARGUMENT: return "42000";
    case ADBC_STATUS_NOT_FOUND: return "42S02";
    case ADBC_STATUS_ALREADY_EXISTS: return "42S01";
    default: return "HY000";
  }
}

}  // namespace

void SetError(AdbcError* error, AdbcStatusCode code, std::string_view message) noexcept {
  if (!error) return;
  if (error->release) error->release(error);
  // Only 1.1 callers (vendor_code == PRIVATE_DATA from ADBC_ERROR_INIT) have
  // private_data/private_driver fields; 1.0-sized errors must not be touched there.
  if (error->vendor_code == ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA) {
    error->private_data = nullptr;
  } else {
    error->vendor_code = 0;
  }
  std::memcpy(error->sqlstate, SqlState(code), 5);
  auto* text = new (std::nothrow) char[message.size() + 1];
  if (text) {
    std::memcpy(text, message.data(), message.size());
    text[message.size()] = '\0';
    error->message = text;
    error->release = ReleaseAllocatedError;
  } else {
    error->message = const_cast<char*>(kOutOfMemory);
    error->release = ReleaseStaticError;
  }
}

namespace {

// A stream of one already-built batch (metadata results). Its state is allocated before
// it takes ownership of the caller's schema and array, so a failure leaves them with
// the caller and leaves `out` untouched.
struct SingleBatch {
  ArrowSchema schema{};
  ArrowArray array{};
  ~SingleBatch() {
    if (schema.release) schema.release(&schema);
    if (array.release) array.release(&array);
  }
};

int SingleBatchSchema(ArrowArrayStream* stream, ArrowSchema* out) {
  if (!stream || !stream->private_data || !out) return EINVAL;
  return ArrowSchemaDeepCopy(&static_cast<SingleBatch*>(stream->private_data)->schema, out) == NANOARROW_OK ? 0
                                                                                                           : ENOMEM;
}
int SingleBatchNext(ArrowArrayStream* stream, ArrowArray* out) {
  if (!stream || !stream->private_data || !out) return EINVAL;
  auto& state = *static_cast<SingleBatch*>(stream->private_data);
  *out = state.array;  // the batch once, then end of stream (release == nullptr)
  state.array.release = nullptr;
  return 0;
}
const char* SingleBatchError(ArrowArrayStream*) { return nullptr; }
void SingleBatchRelease(ArrowArrayStream* stream) {
  if (!stream || !stream->release) return;
  delete static_cast<SingleBatch*>(stream->private_data);
  stream->private_data = nullptr;
  stream->release = nullptr;
}

}  // namespace

void ExportSingleBatch(ArrowSchema* schema, ArrowArray* array, ArrowArrayStream* out) {
  auto* state = new (std::nothrow) SingleBatch;
  if (!state) Fail(ADBC_STATUS_INTERNAL, "out of memory");
  state->schema = *schema;
  schema->release = nullptr;
  state->array = *array;
  array->release = nullptr;
  *out = ArrowArrayStream{SingleBatchSchema, SingleBatchNext, SingleBatchError, SingleBatchRelease, state};
}

namespace {

// --------------------------------------------------------------------------
// Objects
// --------------------------------------------------------------------------

std::optional<uint64_t> ParseCount(std::string_view key, std::string_view value, bool allow_zero = false) {
  uint64_t out = 0;
  const auto invalid = [&] {
    Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string(key) + (allow_zero ? " must be zero or a positive integer" : " must be a positive integer"));
  };
  if (value.empty()) invalid();
  for (char c : value) {
    if (c < '0' || c > '9') invalid();
    if (out > (std::numeric_limits<uint64_t>::max() - (c - '0')) / 10)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string(key) + " is too large");
    out = out * 10 + static_cast<uint64_t>(c - '0');
  }
  if (out == 0 && !allow_zero) Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string(key) + " must be positive");
  return out;
}

constexpr std::string_view kCpuThreads = "quixote.cpu_threads";
constexpr std::string_view kIoThreads = "quixote.io_threads";
constexpr std::string_view kMemoryLimit = "quixote.memory_limit";
constexpr std::string_view kQueryMemoryLimit = "quixote.query_memory_limit";
// EXPERIMENTAL: this can still change. An option of a statement: sql or sancho.
constexpr std::string_view kStatementLanguage = "quixote.statement.language";
constexpr std::string_view kKeptMemoryLimit = "quixote.kept_memory_limit";

struct DatabaseState {
  std::mutex mutex;
  std::optional<std::size_t> cpu_threads;
  std::optional<std::size_t> io_threads;
  std::optional<uint64_t> memory_limit;
  std::optional<uint64_t> query_memory_limit;
  std::optional<uint64_t> kept_memory_limit;
  RuntimeOptions resolved_options{};
  uint64_t resolved_query_memory_limit = 0;
  std::shared_ptr<Runtime> runtime;
  std::shared_ptr<detail::DatabaseCatalog> catalog;
  std::atomic<int64_t> connections{0};

  std::pair<RuntimeOptions, uint64_t> EffectiveOptionsLocked() const {
    if (runtime) return {resolved_options, resolved_query_memory_limit};
    auto options = RuntimeOptions::HostDefaults();
    if (cpu_threads) {
      options.cpu_threads = *cpu_threads;
      if (!io_threads) options.io_threads = RuntimeOptions::DefaultIoThreads(options.cpu_threads);
    }
    if (io_threads) options.io_threads = *io_threads;
    if (memory_limit) options.memory_limit = *memory_limit;
    options.kept_memory_limit = std::min(
        kept_memory_limit.value_or(RuntimeOptions::DefaultKeptMemoryLimit(options.memory_limit)), options.memory_limit);
    const uint64_t query_limit =
        query_memory_limit ? *query_memory_limit : RuntimeOptions::DefaultQueryMemoryLimit(options.memory_limit);
    return {options, query_limit};
  }
};

struct ConnectionState {
  DatabaseState* database = nullptr;
  std::unique_ptr<Session> session;
  // The connection, until it is released, and its open statements. The last one deletes this.
  std::atomic<int64_t> users{1};
  void Leave() noexcept {
    if (users.fetch_sub(1) == 1) delete this;
  }
  std::mutex mutex;  // serializes statement work and metadata on this connection
  uint64_t query_memory_limit = 0;  // also caps data buffered by BindStream
  // Advanced by ConnectionCancel; operations and streams started earlier observe the change.
  // Shared with streams, which can outlive the connection.
  std::shared_ptr<std::atomic<uint64_t>> cancel_epoch = std::make_shared<std::atomic<uint64_t>>(0);
  // Running operations plus unfinished result streams; ConnectionCancel needs one.
  // Shared with streams, which can outlive the connection.
  std::shared_ptr<std::atomic<int64_t>> busy = std::make_shared<std::atomic<int64_t>>(0);
};

// One query execution or materialized statement result exported as a stream. Shared
// by the statement (to cancel or invalidate it) and the stream (to pull batches).
struct Execution {
  std::mutex mutex;  // serializes the consumer's stream callbacks
  std::optional<ResultStream> stream;
  ArrowArrayStream inner{};  // non-null for materialized Count / EXPLAIN ANALYZE streams
  std::function<void()> cancel;
  std::atomic<bool> invalidated{false};
  std::atomic<bool> done{false};
  std::shared_ptr<std::atomic<int64_t>> busy;
  Schema schema;
  AdbcStatusCode last_status = ADBC_STATUS_OK;
  AdbcError last_error = ADBC_ERROR_INIT;
  ~Execution() {
    if (inner.release) inner.release(&inner);
    Finish();
    if (last_error.release) last_error.release(&last_error);
  }
  // The stream ended, failed or was invalidated: nothing is left to cancel.
  void Finish() noexcept {
    if (!done.exchange(true) && busy) --*busy;
  }
  void Invalidate() noexcept {
    invalidated = true;
    if (cancel) cancel();
    Finish();
  }
  void CloseStream() noexcept {
    std::lock_guard lock(mutex);
    stream.reset();
  }
};

enum class IngestMode { Create, Append, Replace, CreateAppend };

// Bound parameters or ingest data, kept as the caller's Arrow structures so that
// anonymous, duplicate or null-typed parameter columns need no table conversion.
struct BoundData {
  ArrowSchema schema{};
  std::vector<ArrowArray> batches;
  // Batches already imported by ToTable while converting multi-batch ingest data,
  // retained so an allocation failure leaves every batch available on retry.
  std::vector<Batch> converted;
  // Ingest data converted from batches (which conversion consumes), kept so that a
  // failed ingest can run again.
  std::optional<Table> table;
  BoundData() = default;
  BoundData(const BoundData&) = delete;
  BoundData& operator=(const BoundData&) = delete;
  ~BoundData() {
    for (auto& batch : batches) {
      if (batch.release) batch.release(&batch);
    }
    if (schema.release) schema.release(&schema);
  }
};

struct StatementState {
  ConnectionState* connection = nullptr;
  std::optional<std::string> sql;
  bool sancho = false;  // `sql` is a program in Sancho.
  std::optional<std::vector<sql::StatementAst>> prepared;  // Not for Sancho.
  std::unique_ptr<BoundData> bound;
  std::optional<std::string> target_table, target_catalog, target_schema;
  // The query that the statement had when it got the target of an ingest that has not been executed yet.
  std::optional<std::string> sql_before_ingest;
  bool temporary = false;
  IngestMode mode = IngestMode::Create;
  // Written by execute calls and read by StatementCancel from another thread.
  // Leaf lock because Apple libc++ does not implement std::atomic<std::shared_ptr<T>>.
  mutable std::mutex active_mutex;
  std::shared_ptr<Execution> active;
  std::atomic<bool> executing{false};         // StatementExecuteQuery loop in progress
  std::atomic<bool> binding{false};           // BindStream or ingest in progress
  std::atomic<bool> cancel_requested{false};  // checked by binding, ingest, and script execution
  detail::CancelSource* planning = nullptr;  // Of the operation in progress. Needs active_mutex.

  // Goes back from an ingest that cannot run to the query before it. The cursor of the Python driver manager takes the
  // statement to have that query until it executes the ingest, and does not send the same text again. The parameters
  // of its next call would then be the data of the ingest. Without a query before it, the ingest can be tried again.
  void LeaveIngest() noexcept {
    if (!target_table || !sql_before_ingest) return;
    sql.swap(sql_before_ingest);
    sql_before_ingest.reset();
    target_table.reset();
    bound.reset();
  }

  std::shared_ptr<Execution> LoadActive() const noexcept {
    std::lock_guard lock(active_mutex);
    return active;
  }
  void SetActive(std::shared_ptr<Execution> next) noexcept {
    std::shared_ptr<Execution> previous;
    {
      std::lock_guard lock(active_mutex);
      previous = std::move(active);
      active = std::move(next);
    }
  }
  void InvalidateActive() noexcept {
    std::shared_ptr<Execution> previous;
    {
      std::lock_guard lock(active_mutex);
      previous = std::move(active);
    }
    if (previous) previous->Invalidate();
  }
};

// Leaves the ingest if its data cannot be bound.
struct BindingGuard {
  StatementState& st;
  int before = std::uncaught_exceptions();
  ~BindingGuard() {
    if (std::uncaught_exceptions() > before) st.LeaveIngest();
  }
};

// Counts as work of a connection that ConnectionCancel can stop. As in Operation, a cancel that sees it
// also advances the epoch past it, even if the session has no statement to cancel yet.
struct Busy {
  explicit Busy(ConnectionState& conn) : conn(conn), epoch(conn.cancel_epoch->load()) { ++*conn.busy; }
  ~Busy() { --*conn.busy; }
  Busy(const Busy&) = delete;
  Busy& operator=(const Busy&) = delete;
  bool Cancelled() const { return conn.cancel_epoch->load() != epoch; }
  ConnectionState& conn;
  const uint64_t epoch;
};

// Marks an operation in progress for StatementCancel and ConnectionCancel.
struct Operation {
  // The epoch is read before busy is raised, so a ConnectionCancel that sees this
  // operation also advances the epoch past it. A statement has one operation at a time.
  Operation(StatementState& st, std::atomic<bool>& flag)
      : st(st), flag(flag), epoch(st.connection->cancel_epoch->load()) {
    {
      std::lock_guard lock(st.active_mutex);
      st.planning = &planning;
    }
    st.cancel_requested = false;
    flag = true;
    ++*st.connection->busy;
  }
  ~Operation() {
    flag = false;
    --*st.connection->busy;
    std::lock_guard lock(st.active_mutex);
    st.planning = nullptr;
  }
  Operation(const Operation&) = delete;
  Operation& operator=(const Operation&) = delete;
  // StatementCancel, or ConnectionCancel since this operation started.
  bool Cancelled() const { return st.cancel_requested || st.connection->cancel_epoch->load() != epoch; }
  void Check() const { if (Cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled"); }
  StatementState& st;
  std::atomic<bool>& flag;
  uint64_t epoch;
  // What is planned meanwhile, on this thread, ends as soon as StatementCancel is called, and not only when somebody asks
  // Cancelled(). Other statements of the connection go on.
  detail::CancelSource planning;
  const detail::CancelledWith cancelled_with{&planning.token()};
};

template <class T>
T* Get(void* private_data, const char* what) {
  if (!private_data) Fail(ADBC_STATUS_INVALID_STATE, std::string(what) + " is not initialized");
  return static_cast<T*>(private_data);
}

// --------------------------------------------------------------------------
// Result stream
// --------------------------------------------------------------------------

struct StreamPrivate {
  std::shared_ptr<Execution> execution;
};

int StreamCode(AdbcStatusCode code) {
  switch (code) {
    case ADBC_STATUS_INVALID_ARGUMENT: return EINVAL;
    case ADBC_STATUS_CANCELLED: return ECANCELED;
    case ADBC_STATUS_NOT_IMPLEMENTED: return ENOSYS;
    case ADBC_STATUS_INTERNAL: return ENOMEM;
    default: return EIO;
  }
}

int Record(Execution& e, AdbcStatusCode code, std::string_view message) {
  e.Finish();  // a failed stream has nothing left to cancel
  e.last_status = code;
  SetError(&e.last_error, code, message);
  return StreamCode(code);
}

template <class F>
int StreamCall(Execution& e, F&& fn) noexcept {
  try {
    return fn();
  } catch (const DriverError& err) {
    return Record(e, err.code, err.message);
  } catch (const EngineError& err) {
    return Record(e, StatusFromEngine(err.code()), err.what());
  } catch (const std::bad_alloc&) {
    return Record(e, ADBC_STATUS_INTERNAL, "out of memory");
  } catch (const std::exception& err) {
    return Record(e, ADBC_STATUS_INTERNAL, err.what());
  } catch (...) {
    return Record(e, ADBC_STATUS_INTERNAL, "unknown native exception");
  }
}

int StreamGetSchema(ArrowArrayStream* stream, ArrowSchema* out);
int StreamGetNext(ArrowArrayStream* stream, ArrowArray* out);
const char* StreamGetLastError(ArrowArrayStream* stream);
void StreamRelease(ArrowArrayStream* stream);

Execution& StreamExecution(ArrowArrayStream* stream) {
  return *static_cast<StreamPrivate*>(stream->private_data)->execution;
}

int StreamGetSchema(ArrowArrayStream* stream, ArrowSchema* out) {
  if (!stream || !stream->release || !stream->private_data || !out) return EINVAL;
  auto& e = StreamExecution(stream);
  std::lock_guard lock(e.mutex);
  return StreamCall(e, [&] {
    detail::interop::WriteSchema(e.schema, out);
    return 0;
  });
}

int StreamGetNext(ArrowArrayStream* stream, ArrowArray* out) {
  if (!stream || !stream->release || !stream->private_data || !out) return EINVAL;
  auto& e = StreamExecution(stream);
  std::lock_guard lock(e.mutex);
  return StreamCall(e, [&] {
    if (e.invalidated) Fail(ADBC_STATUS_CANCELLED, "statement was re-executed, cancelled or released");
    if (e.inner.release) {
      ArrowArray batch{};
      const int rc = e.inner.get_next(&e.inner, &batch);
      if (rc != 0) {
        const char* message = e.inner.get_last_error ? e.inner.get_last_error(&e.inner) : nullptr;
        Fail(ADBC_STATUS_INTERNAL, message ? message : std::strerror(rc));
      }
      if (!batch.release) {
        e.inner.release(&e.inner);
        e.Finish();
        out->release = nullptr;
        return 0;
      }
      *out = batch;
      return 0;
    }
    std::optional<Batch> batch;
    if (e.stream) batch = e.stream->Next();
    if (e.invalidated) Fail(ADBC_STATUS_CANCELLED, "statement was re-executed, cancelled or released");
    if (!batch) {
      e.stream.reset();
      e.Finish();
      out->release = nullptr;
      return 0;
    }
    detail::interop::WriteArray(*batch, out);
    return 0;
  });
}

const char* StreamGetLastError(ArrowArrayStream* stream) {
  if (!stream || !stream->release || !stream->private_data) return nullptr;
  auto& e = StreamExecution(stream);
  return e.last_error.message;
}

void StreamRelease(ArrowArrayStream* stream) {
  if (!stream || !stream->release) return;
  auto* state = static_cast<StreamPrivate*>(stream->private_data);
  if (state) {
    {
      // Wait for any in-flight callback, then drop this execution's stream only.
      std::lock_guard lock(state->execution->mutex);
      try { state->execution->stream.reset(); } catch (...) {}
      if (state->execution->inner.release) state->execution->inner.release(&state->execution->inner);
    }
    state->execution->Finish();  // nothing is left for ConnectionCancel to stop
    delete state;
  }
  stream->private_data = nullptr;
  stream->release = nullptr;
}

void ExportExecution(std::shared_ptr<Execution> execution, ArrowArrayStream* out) {
  auto state = std::make_unique<StreamPrivate>();
  state->execution = std::move(execution);
  out->get_schema = StreamGetSchema;
  out->get_next = StreamGetNext;
  out->get_last_error = StreamGetLastError;
  out->release = StreamRelease;
  out->private_data = state.release();
}

void ExportMaterialized(ArrowArrayStream inner, Schema schema, StatementState& st, ArrowArrayStream* out) {
  struct OwnedStream {
    ArrowArrayStream value;
    ~OwnedStream() { if (value.release) value.release(&value); }
  } owned{inner};
  auto execution = std::make_shared<Execution>();
  execution->schema = std::move(schema);
  execution->inner = owned.value;
  owned.value.release = nullptr;
  execution->busy = st.connection->busy;
  auto state = std::make_unique<StreamPrivate>();
  state->execution = execution;
  // Nothing below can throw, so busy and st.active stay consistent with the exported stream.
  ++*execution->busy;
  st.SetActive(std::move(execution));
  out->get_schema = StreamGetSchema;
  out->get_next = StreamGetNext;
  out->get_last_error = StreamGetLastError;
  out->release = StreamRelease;
  out->private_data = state.release();
}

std::shared_ptr<Execution> StartStream(const Query& query, const ConnectionState& conn,
                                       ExecutionOptions options = {}) {
  auto execution = std::make_shared<Execution>();
  execution->schema = query.schema();
  auto stream = detail::QueryAccess::StartStream(query, options);
  execution->cancel = detail::QueryAccess::CancelHandle(stream);
  execution->stream.emplace(std::move(stream));
  execution->busy = conn.busy;
  ++*conn.busy;
  return execution;
}

// Runs an execution to its end on this thread. StatementCancel invalidates it;
// ConnectionCancel makes its stream fail.
void Drain(Execution& execution) {
  struct Done {
    Execution& e;
    ~Done() { e.Finish(); }
  } done{execution};
  std::lock_guard lock(execution.mutex);
  while (!execution.invalidated && execution.stream && execution.stream->Next()) {}
  if (execution.invalidated) {
    execution.stream.reset();
    Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
  }
}

// --------------------------------------------------------------------------
// Parameters
// --------------------------------------------------------------------------

struct ArrayViewOwner {
  ArrowArrayView value{};
  ~ArrayViewOwner() { ArrowArrayViewReset(&value); }
};

TimeUnit UnitOf(ArrowTimeUnit unit) {
  switch (unit) {
    case NANOARROW_TIME_UNIT_SECOND: return TimeUnit::Second;
    case NANOARROW_TIME_UNIT_MILLI: return TimeUnit::Milli;
    case NANOARROW_TIME_UNIT_MICRO: return TimeUnit::Micro;
    case NANOARROW_TIME_UNIT_NANO: return TimeUnit::Nano;
  }
  Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow time unit");
}

// SQL type of a bound Arrow column; an Arrow null column takes the type the statement expects.
Type ParamType(const ArrowSchemaView& view, const std::optional<Type>& inferred) {
  switch (view.type) {
    case NANOARROW_TYPE_NA: return inferred.value_or(Type::Int32);
    case NANOARROW_TYPE_BOOL: return Type::Boolean;
    case NANOARROW_TYPE_INT8: return Type::Int8;
    case NANOARROW_TYPE_INT16: return Type::Int16;
    case NANOARROW_TYPE_INT32: return Type::Int32;
    case NANOARROW_TYPE_INT64: return Type::Int64;
    case NANOARROW_TYPE_UINT8: return Type::UInt8;
    case NANOARROW_TYPE_UINT16: return Type::UInt16;
    case NANOARROW_TYPE_UINT32: return Type::UInt32;
    case NANOARROW_TYPE_UINT64: return Type::UInt64;
    case NANOARROW_TYPE_FLOAT: return Type::Float32;
    case NANOARROW_TYPE_DOUBLE: return Type::Float64;
    case NANOARROW_TYPE_STRING: case NANOARROW_TYPE_STRING_VIEW: return Type::Utf8;
    case NANOARROW_TYPE_LARGE_STRING: return Type::LargeUtf8();
    case NANOARROW_TYPE_BINARY: case NANOARROW_TYPE_BINARY_VIEW: return Type::Binary();
    case NANOARROW_TYPE_LARGE_BINARY: return Type::LargeBinary();
    case NANOARROW_TYPE_DATE32: return Type::Date32;
    case NANOARROW_TYPE_DATE64: return Type::Date64();
    case NANOARROW_TYPE_TIMESTAMP: return Type::Timestamp(UnitOf(view.time_unit), view.timezone ? view.timezone : "");
    case NANOARROW_TYPE_TIME32: case NANOARROW_TYPE_TIME64: return Type::Time(UnitOf(view.time_unit));
    case NANOARROW_TYPE_DURATION: return Type::Duration(UnitOf(view.time_unit));
    case NANOARROW_TYPE_DECIMAL128: return Type::Decimal128(view.decimal_precision, view.decimal_scale);
    default: Fail(ADBC_STATUS_NOT_IMPLEMENTED, "unsupported parameter type: " + std::string(ArrowTypeString(view.type)));
  }
}


template <class T>
T LoadUnaligned(const void* base, int64_t index) noexcept {
  T value{};
  std::memcpy(&value, static_cast<const uint8_t*>(base) + static_cast<size_t>(index) * sizeof(T), sizeof(T));
  return value;
}

bool BitIsSet(const void* bitmap, int64_t index) noexcept {
  if (!bitmap) return true;
  const auto byte = static_cast<const uint8_t*>(bitmap)[static_cast<size_t>(index >> 3)];
  return ((byte >> (index & 7)) & 1u) != 0;
}

// Validates selected child offsets/views with unaligned-safe loads before reading parameter values.
void ValidateParamChild(const ArrowSchemaView& schema_view, const ArrowArray& child,
                        int64_t struct_offset, int64_t struct_length) {
  if (child.length < 0 || child.offset < 0 || child.length > INT64_MAX - child.offset)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid parameter child array range");
  if (struct_offset > child.length || struct_length > child.length - struct_offset)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "parameter child array is shorter than selected range");
  if (child.null_count < -1 || child.null_count > child.length)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid parameter child null count");
  if (child.dictionary)
    Fail(ADBC_STATUS_NOT_IMPLEMENTED, "dictionary parameter arrays are unsupported");
  if (schema_view.type == NANOARROW_TYPE_NA) return;
  if (child.null_count > 0 && (!child.buffers || child.n_buffers < 1 || !child.buffers[0]))
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "parameter child nulls require a validity buffer");
  if (struct_length == 0) return;

  const int64_t start = child.offset + struct_offset;
  if (struct_length > INT64_MAX - start - 1)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "parameter child array range overflows");
  const int64_t end = start + struct_length;
  switch (schema_view.type) {
    case NANOARROW_TYPE_STRING:
    case NANOARROW_TYPE_BINARY: {
      if (!child.buffers || child.n_buffers < 3 || !child.buffers[1])
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter offsets buffer");
      int64_t prev = LoadUnaligned<int32_t>(child.buffers[1], start);
      if (prev < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative parameter byte offset");
      for (int64_t i = start + 1; i <= end; ++i) {
        const int64_t cur = LoadUnaligned<int32_t>(child.buffers[1], i);
        if (cur < prev) Fail(ADBC_STATUS_INVALID_ARGUMENT, "non-monotonic parameter byte offsets");
        prev = cur;
      }
      if (prev > 0 && !child.buffers[2])
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter byte data buffer");
      return;
    }
    case NANOARROW_TYPE_LARGE_STRING:
    case NANOARROW_TYPE_LARGE_BINARY: {
      if (!child.buffers || child.n_buffers < 3 || !child.buffers[1])
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter offsets buffer");
      int64_t prev = LoadUnaligned<int64_t>(child.buffers[1], start);
      if (prev < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative parameter byte offset");
      for (int64_t i = start + 1; i <= end; ++i) {
        const int64_t cur = LoadUnaligned<int64_t>(child.buffers[1], i);
        if (cur < prev) Fail(ADBC_STATUS_INVALID_ARGUMENT, "non-monotonic parameter byte offsets");
        prev = cur;
      }
      if (prev > 0 && !child.buffers[2])
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter byte data buffer");
      return;
    }
    case NANOARROW_TYPE_STRING_VIEW:
    case NANOARROW_TYPE_BINARY_VIEW: {
      if (!child.buffers || child.n_buffers < 3 || !child.buffers[1])
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter view buffers");
      const int64_t n_variadic = child.n_buffers - 3;
      const void* sizes_buf = child.buffers[child.n_buffers - 1];
      if (n_variadic > 0 && !sizes_buf)
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter variadic buffer sizes");
      for (int64_t k = 0; k < n_variadic; ++k) {
        const int64_t sz = LoadUnaligned<int64_t>(sizes_buf, k);
        if (sz < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative parameter variadic buffer size");
        if (sz > 0 && !child.buffers[2 + k])
          Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter variadic data buffer");
      }
      return;
    }
    default:
      if (!child.buffers || child.n_buffers < 2 || !child.buffers[1])
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing parameter data buffer");
      return;
  }
}

// Recursively validates Arrow schema structure before accessing children or calling nanoarrow.
void PreflightSchema(const ArrowSchema* schema, size_t depth = 0) {
  if (depth > 64) Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow schema nesting depth exceeds limit");
  if (!schema || !schema->release || !schema->format)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid or released Arrow schema");
  if (schema->n_children < 0 || (schema->n_children > 0 && !schema->children))
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow schema children");
  for (int64_t i = 0; i < schema->n_children; ++i) PreflightSchema(schema->children[i], depth + 1);
  if (schema->dictionary) PreflightSchema(schema->dictionary, depth + 1);
}

// Recursively validates Arrow array structure, buffer counts/pointers, children and extent
// arithmetic before calling nanoarrow (which dereferences buffers/children before checking counts).
void PreflightArray(const ArrowArrayView& view, const ArrowArray* array, size_t depth = 0) {
  if (depth > 64) Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow array nesting depth exceeds limit");
  if (!array || !array->release) Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid or released Arrow array");
  if (array->length < 0 || array->offset < 0 || array->length > INT64_MAX - array->offset)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow array range");
  if (array->null_count < -1 || array->null_count > array->length)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow array null count");

  const bool is_view = view.storage_type == NANOARROW_TYPE_STRING_VIEW || view.storage_type == NANOARROW_TYPE_BINARY_VIEW;
  const int max_fixed = is_view ? NANOARROW_BINARY_VIEW_FIXED_BUFFERS : NANOARROW_MAX_FIXED_BUFFERS;
  int64_t fixed_buffers = 0;
  for (int i = 0; i < max_fixed; ++i) {
    if (view.layout.buffer_type[i] == NANOARROW_BUFFER_TYPE_NONE) break;
    ++fixed_buffers;
  }
  if (is_view) {
    if (array->n_buffers < fixed_buffers + 1 || array->n_buffers - fixed_buffers - 1 > INT32_MAX || !array->buffers)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow view array buffers");
  } else {
    if (array->n_buffers != fixed_buffers || (fixed_buffers > 0 && !array->buffers))
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow array buffers");
  }

  // Guard nanoarrow's intermediate bit/byte extent arithmetic before ValidateMinimal runs.
  const int64_t extent = array->offset + array->length;
  for (int i = 0; i < fixed_buffers; ++i) {
    const int64_t bits = view.layout.element_size_bits[i];
    switch (view.layout.buffer_type[i]) {
      case NANOARROW_BUFFER_TYPE_VALIDITY:
        if (extent > INT64_MAX - 7) Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow array validity extent overflows");
        if (array->null_count > 0 && !array->buffers[i])
          Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow array nulls require a validity buffer");
        break;
      case NANOARROW_BUFFER_TYPE_DATA_OFFSET: {
        const int64_t elem_bytes = bits > 0 ? bits / 8 : 1;
        if (extent == INT64_MAX || (extent + 1) > INT64_MAX / elem_bytes)
          Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow array offset extent overflows");
        break;
      }
      case NANOARROW_BUFFER_TYPE_SIZE:
      case NANOARROW_BUFFER_TYPE_VIEW_OFFSET: {
        const int64_t elem_bytes = bits > 0 ? bits / 8 : 1;
        if (extent > INT64_MAX / elem_bytes) Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow array buffer extent overflows");
        break;
      }
      case NANOARROW_BUFFER_TYPE_DATA:
        if (bits > 0 && extent > (INT64_MAX - 7) / bits)
          Fail(ADBC_STATUS_INVALID_ARGUMENT, "Arrow array bit extent overflows");
        break;
      default:
        break;
    }
  }

  if (array->n_children != view.n_children || (view.n_children > 0 && !array->children))
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid Arrow array children");
  for (int64_t i = 0; i < view.n_children; ++i) PreflightArray(*view.children[i], array->children[i], depth + 1);
  if ((array->dictionary != nullptr) != (view.dictionary != nullptr))
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "mismatched Arrow dictionary array");
  if (array->dictionary) PreflightArray(*view.dictionary, array->dictionary, depth + 1);
}

// One row of parameters per bound row. Columns are positional: their names are ignored.
std::vector<std::vector<sql::BoundParam>> ParamRows(const BoundData& bound,
                                                    const std::vector<std::optional<Type>>& inferred) {
  ArrowError error;
  PreflightSchema(&bound.schema);
  const auto columns = static_cast<size_t>(bound.schema.n_children);
  std::vector<ArrowSchemaView> views(columns);
  std::vector<Type> types;
  types.reserve(columns);
  for (size_t c = 0; c < columns; ++c) {
    const ArrowSchema* child_schema = bound.schema.children[c];
    if (child_schema->dictionary)
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "dictionary parameter types are unsupported");
    if (ArrowSchemaViewInit(&views[c], child_schema, &error) != NANOARROW_OK)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string("invalid parameter schema: ") + error.message);
    if (views[c].extension_name.data || views[c].extension_metadata.data)
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "extension parameter types are unsupported");
    if (views[c].type == NANOARROW_TYPE_DECIMAL128 &&
        (views[c].decimal_precision < 1 || views[c].decimal_precision > 38 ||
         views[c].decimal_scale < 0 || views[c].decimal_scale > views[c].decimal_precision))
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "unsupported decimal parameter precision or scale");
    types.push_back(ParamType(views[c], c < inferred.size() ? inferred[c] : std::nullopt));
  }
  ArrayViewOwner view;
  if (ArrowArrayViewInitFromSchema(&view.value, &bound.schema, &error) != NANOARROW_OK)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string("invalid parameter schema: ") + error.message);
  std::vector<std::vector<sql::BoundParam>> rows;
  for (const auto& batch : bound.batches) {
    PreflightArray(view.value, &batch);
    // Use minimal validation so foreign unaligned buffers never trigger UB inside nanoarrow.
    if (ArrowArrayViewSetArrayMinimal(&view.value, &batch, &error) != NANOARROW_OK)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string("invalid parameter array: ") + error.message);
    for (size_t c = 0; c < columns; ++c) {
      ValidateParamChild(views[c], *batch.children[c], batch.offset, batch.length);
    }
    for (int64_t row_index = 0; row_index < batch.length; ++row_index) {
      // A null struct row makes every parameter null. Children are not offset by
      // the struct's slice offset, so their row is shifted explicitly.
      const bool null_row = batch.buffers && batch.n_buffers > 0 && batch.buffers[0] &&
                            !BitIsSet(batch.buffers[0], batch.offset + row_index);
      const int64_t r = batch.offset + row_index;
      std::vector<sql::BoundParam> row(columns);
      for (size_t c = 0; c < columns; ++c) {
        const ArrowArray& child = *batch.children[c];
        const int64_t phys = child.offset + r;
        auto& p = row[c];
        p.type = types[c];
        p.is_null = null_row || views[c].type == NANOARROW_TYPE_NA ||
                    (child.buffers && child.n_buffers > 0 && child.buffers[0] && !BitIsSet(child.buffers[0], phys));
        if (p.is_null) continue;
        const void* buf1 = child.buffers[1];
        switch (views[c].type) {
          case NANOARROW_TYPE_BOOL: p.bool_val = BitIsSet(buf1, phys); break;
          case NANOARROW_TYPE_INT8: p.int_val = LoadUnaligned<int8_t>(buf1, phys); break;
          case NANOARROW_TYPE_INT16: p.int_val = LoadUnaligned<int16_t>(buf1, phys); break;
          case NANOARROW_TYPE_INT32: case NANOARROW_TYPE_DATE32:
            p.int_val = LoadUnaligned<int32_t>(buf1, phys);
            break;
          case NANOARROW_TYPE_INT64: case NANOARROW_TYPE_DATE64:
            p.int_val = LoadUnaligned<int64_t>(buf1, phys);
            break;
          case NANOARROW_TYPE_TIMESTAMP: case NANOARROW_TYPE_TIME64: case NANOARROW_TYPE_DURATION:
            p.int_val = LoadUnaligned<int64_t>(buf1, phys);  // ticks of the column's own unit
            break;
          case NANOARROW_TYPE_TIME32: p.int_val = LoadUnaligned<int32_t>(buf1, phys); break;
          case NANOARROW_TYPE_UINT8: p.uint_val = LoadUnaligned<uint8_t>(buf1, phys); break;
          case NANOARROW_TYPE_UINT16: p.uint_val = LoadUnaligned<uint16_t>(buf1, phys); break;
          case NANOARROW_TYPE_UINT32: p.uint_val = LoadUnaligned<uint32_t>(buf1, phys); break;
          case NANOARROW_TYPE_UINT64: p.uint_val = LoadUnaligned<uint64_t>(buf1, phys); break;
          case NANOARROW_TYPE_FLOAT: p.float32_val = LoadUnaligned<float>(buf1, phys); break;
          case NANOARROW_TYPE_DOUBLE: p.float_val = LoadUnaligned<double>(buf1, phys); break;
          case NANOARROW_TYPE_DECIMAL128: {
            uint64_t words[2];
            std::memcpy(words, static_cast<const uint8_t*>(buf1) + static_cast<size_t>(phys) * 16, 16);
            const auto value = static_cast<detail::Int128>(
                (static_cast<unsigned __int128>(words[1]) << 64) | words[0]);
            p.decimal_str = detail::DecimalString(value, views[c].decimal_scale);
            break;
          }
          case NANOARROW_TYPE_STRING: case NANOARROW_TYPE_BINARY: {
            const int64_t start_off = LoadUnaligned<int32_t>(buf1, phys);
            const int64_t end_off = LoadUnaligned<int32_t>(buf1, phys + 1);
            const auto len = static_cast<size_t>(end_off - start_off);
            if (len > 0) p.text_val.assign(static_cast<const char*>(child.buffers[2]) + start_off, len);
            break;
          }
          case NANOARROW_TYPE_LARGE_STRING: case NANOARROW_TYPE_LARGE_BINARY: {
            const int64_t start_off = LoadUnaligned<int64_t>(buf1, phys);
            const int64_t end_off = LoadUnaligned<int64_t>(buf1, phys + 1);
            const auto len = static_cast<size_t>(end_off - start_off);
            if (len > 0) p.text_val.assign(static_cast<const char*>(child.buffers[2]) + start_off, len);
            break;
          }
          case NANOARROW_TYPE_STRING_VIEW: case NANOARROW_TYPE_BINARY_VIEW: {
            uint8_t raw[16];
            std::memcpy(raw, static_cast<const uint8_t*>(buf1) + static_cast<size_t>(phys) * 16, 16);
            int32_t sz = 0;
            std::memcpy(&sz, raw, 4);
            if (sz < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative parameter string/binary view length");
            if (sz <= 12) {
              p.text_val.assign(reinterpret_cast<const char*>(raw + 4), static_cast<size_t>(sz));
            } else {
              int32_t buf_idx = 0, buf_off = 0;
              std::memcpy(&buf_idx, raw + 8, 4);
              std::memcpy(&buf_off, raw + 12, 4);
              const int64_t n_variadic = child.n_buffers - 3;
              if (buf_idx < 0 || buf_idx >= n_variadic || buf_off < 0)
                Fail(ADBC_STATUS_INVALID_ARGUMENT, "out-of-range parameter view buffer reference");
              const int64_t buf_sz = LoadUnaligned<int64_t>(child.buffers[child.n_buffers - 1], buf_idx);
              if (static_cast<int64_t>(buf_off) > buf_sz || sz > buf_sz - buf_off)
                Fail(ADBC_STATUS_INVALID_ARGUMENT, "parameter view slice exceeds variadic buffer size");
              p.text_val.assign(static_cast<const char*>(child.buffers[2 + buf_idx]) + buf_off, static_cast<size_t>(sz));
            }
            break;
          }
          default:
            Fail(ADBC_STATUS_NOT_IMPLEMENTED, "unsupported parameter type");
        }
      }
      rows.push_back(std::move(row));
    }
  }
  return rows;
}

// The bytes that arrays reference in their buffers, children and dictionaries, computed with unaligned-safe reads. All
// arrays must stay alive meanwhile. A buffer counts once, up to the furthest byte: the slices of a table share theirs,
// and each gives the start of a buffer and its own end.
class ReferencedBytes {
 public:
  uint64_t total() const noexcept { return total_; }
  void Add(const ArrowArrayView& view, const ArrowArray& array);

 private:
  void Add(const void* buffer, int64_t size) {
    if (!buffer || size <= 0) return;
    auto& counted = counted_[buffer];
    if (static_cast<uint64_t>(size) <= counted) return;
    const auto more = static_cast<uint64_t>(size) - counted;
    counted = static_cast<uint64_t>(size);
    total_ = more > std::numeric_limits<uint64_t>::max() - total_ ? std::numeric_limits<uint64_t>::max() : total_ + more;
  }
  std::unordered_map<const void*, uint64_t> counted_;
  uint64_t total_ = 0;
};

void ReferencedBytes::Add(const ArrowArrayView& view, const ArrowArray& array) {
  for (int i = 0; i < 2; ++i)
    if (view.buffer_views[i].size_bytes > 0) Add(view.buffer_views[i].data.data, view.buffer_views[i].size_bytes);
  if (array.offset < 0 || array.length < 0 || array.length > INT64_MAX - array.offset)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid bound array range");
  if (array.length > 0 && array.buffers && array.n_buffers >= 2 && array.buffers[1]) {
    const int64_t end = array.offset + array.length;
    if (view.storage_type == NANOARROW_TYPE_STRING || view.storage_type == NANOARROW_TYPE_BINARY) {
      const int64_t last = LoadUnaligned<int32_t>(array.buffers[1], end);
      if (last < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative byte offset in bound array");
      if (array.n_buffers > 2) Add(array.buffers[2], last);
    } else if (view.storage_type == NANOARROW_TYPE_LARGE_STRING || view.storage_type == NANOARROW_TYPE_LARGE_BINARY) {
      const int64_t last = LoadUnaligned<int64_t>(array.buffers[1], end);
      if (last < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative byte offset in bound array");
      if (array.n_buffers > 2) Add(array.buffers[2], last);
    }
  }
  if ((view.storage_type == NANOARROW_TYPE_STRING_VIEW || view.storage_type == NANOARROW_TYPE_BINARY_VIEW) &&
      view.n_variadic_buffers > 0) {
    if (!array.buffers || array.n_buffers < 3 || !array.buffers[array.n_buffers - 1])
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing variadic buffer sizes in bound array");
    const void* sizes = array.buffers[array.n_buffers - 1];
    for (int32_t i = 0; i < view.n_variadic_buffers; ++i) {
      const int64_t sz = LoadUnaligned<int64_t>(sizes, i);
      if (sz < 0) Fail(ADBC_STATUS_INVALID_ARGUMENT, "negative variadic buffer size in bound array");
      Add(array.buffers[NANOARROW_BINARY_VIEW_FIXED_BUFFERS + i], sz);
    }
  }
  for (int64_t i = 0; i < view.n_children; ++i) {
    if (!array.children || !array.children[i])
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "missing child in bound array");
    Add(*view.children[i], *array.children[i]);
  }
  if (view.dictionary && array.dictionary) Add(*view.dictionary, *array.dictionary);
}

bool ProducesRows(const sql::StatementAst& stmt) {
  return std::holds_alternative<sql::QueryAst>(stmt.body) ||
         std::holds_alternative<sql::ShowTablesAst>(stmt.body) ||
         std::holds_alternative<sql::DescribeAst>(stmt.body) ||
         (std::holds_alternative<sql::ExplainAst>(stmt.body) && !std::get<sql::ExplainAst>(stmt.body).analyze);
}

// --------------------------------------------------------------------------
// Ingest
// --------------------------------------------------------------------------

const Table& ToTable(BoundData& bound) {
  if (!bound.table) {
    Schema schema = detail::interop::ReadSchema(&bound.schema);
    bound.converted.reserve(bound.batches.size());
    for (size_t i = bound.converted.size(); i < bound.batches.size(); ++i) {
      // ReadArray borrows the binding's schema and takes only the array on
      // success. The reserved slot keeps that batch available for retries.
      bound.converted.push_back(detail::interop::ReadArray(&bound.schema, &bound.batches[i]));
    }
    bound.table = Table::FromBatches(std::move(schema), bound.converted);
    bound.converted.clear();
  }
  return *bound.table;
}

int64_t Ingest(StatementState& st, const Operation& operation) {
  if (!st.bound) Fail(ADBC_STATUS_INVALID_STATE, "bulk ingest requires bound data");
  if (st.temporary && (st.target_catalog || st.target_schema))
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "temporary ingest cannot name a catalog or schema");
  auto catalog = detail::CatalogAccess::Get(*st.connection->session);
  catalog->CheckOpen();
  // Resolve the target as SQL does: schema temp is the connection's temporary schema.
  if (st.target_catalog && detail::FoldAscii(*st.target_catalog) != detail::FoldAscii(catalog->database->default_catalog()))
    Fail(ADBC_STATUS_NOT_FOUND, "unknown catalog: " + *st.target_catalog);
  const std::string folded_schema = st.target_schema ? detail::FoldAscii(*st.target_schema) : "";
  const bool temporary = st.temporary || folded_schema == "temp";
  if (!temporary && st.target_schema && folded_schema != detail::FoldAscii(catalog->database->default_schema()))
    Fail(ADBC_STATUS_NOT_FOUND, "unknown schema: " + *st.target_schema);
  auto target = temporary ? catalog->temp : catalog->database;
  using Mode = detail::DatabaseCatalog::IngestMode;
  const Mode mode = st.mode == IngestMode::Append ? Mode::Append
                  : st.mode == IngestMode::Replace ? Mode::Replace
                  : st.mode == IngestMode::CreateAppend ? Mode::CreateAppend : Mode::Create;
  Table data = ToTable(*st.bound);  // a copy: the binding stays usable if ingest fails
  const auto rows = static_cast<int64_t>(data.num_rows());
  const auto status = [&] {
    try {
      auto materialize_scan = [&](const detail::RegisteredScan& scan) {
        auto col = detail::QueryAccess::StartCollect(
            detail::QueryAccess::Make(*st.connection->session, std::make_shared<detail::Input>(scan.plan)));
        while (!col.WaitFor(std::chrono::milliseconds(10))) {
          if (operation.Cancelled()) col.Cancel();
        }
        return col.Finish();
      };
      return catalog->Ingest(*target, target->default_schema(), *st.target_table, std::move(data), mode,
                             [&] { return operation.Cancelled(); }, materialize_scan);
    } catch (const EngineError& e) {
      if (e.code() != ErrorCode::Invalid) throw;
      throw EngineError(e.code(), "ingest into " + *st.target_table + ": " + e.what());
    }
  }();
  switch (status) {
    case detail::DatabaseCatalog::IngestStatus::Ok: break;
    case detail::DatabaseCatalog::IngestStatus::Cancelled:
      Fail(ADBC_STATUS_CANCELLED, "ingest was cancelled");
    case detail::DatabaseCatalog::IngestStatus::NotFound:
      Fail(ADBC_STATUS_NOT_FOUND, "ingest target does not exist: " + *st.target_table);
    case detail::DatabaseCatalog::IngestStatus::AlreadyExists:
      Fail(ADBC_STATUS_ALREADY_EXISTS, "ingest target already exists: " + *st.target_table);
    case detail::DatabaseCatalog::IngestStatus::SchemaMismatch:
      Fail(ADBC_STATUS_ALREADY_EXISTS, "ingest data does not match the schema of " + *st.target_table);
  }
  st.bound.reset();
  return rows;
}

// --------------------------------------------------------------------------
// Execution
// --------------------------------------------------------------------------

const std::vector<sql::StatementAst>& Parsed(StatementState& st) {
  if (!st.prepared) {
    if (!st.sql) Fail(ADBC_STATUS_INVALID_STATE, "statement has no SQL query");
    auto statements = sql::ParseScript(*st.sql);
    if (statements.empty()) Fail(ADBC_STATUS_INVALID_ARGUMENT, "empty SQL query");
    size_t parameters = 0;
    for (const auto& stmt : statements) parameters += stmt.param_count;
    if (statements.size() > 1 && parameters > 0)
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "parameters are supported only in single-statement queries");
    st.prepared = std::move(statements);
  }
  return *st.prepared;
}

const std::string& SanchoProgram(const StatementState& st) {
  if (!st.sql) Fail(ADBC_STATUS_INVALID_STATE, "statement has no Sancho program");
  if (st.bound) Fail(ADBC_STATUS_NOT_IMPLEMENTED, "a Sancho program takes no parameters");
  return *st.sql;
}

// Refuses a program that no table can make right. A large one takes a while.
void CheckSancho(StatementState& st) {
  const auto& program = SanchoProgram(st);
  const Operation operation(st, st.executing);
  detail::PlanWork work{detail::PlanWorkFor(program.size()), [&] {
    if (operation.Cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
  }};
  const detail::PlanWorkScope scope(work);
  sancho::ProgramText text(sancho::Gather(program, {}));
  (void)sancho::Read(text, {}, work);
}

// Whether a value depends on nothing but itself and the parameters. A subquery can read the table that the rows go to,
// and a function can give something else each time.
bool IsPlainValue(const sql::ExprAst& value) {
  using enum sql::ExprKind;
  switch (value.kind) {
    case Number: case String: case Boolean: case Null: case Date: case Timestamp: case Decimal: case Param: return true;
    case Unary: case Cast: return value.ast_depth < 8 && std::ranges::all_of(value.args, IsPlainValue);
    default: return false;
  }
}

// Whether a statement is INSERT ... VALUES with one row of plain values.
bool InsertsPlainRow(const sql::StatementAst& stmt) {
  const auto* insert = std::get_if<sql::InsertAst>(&stmt.body);
  if (!insert || !insert->query || !stmt.limit_params.empty()) return false;
  const auto& query = *insert->query;
  const auto* values = std::get_if<sql::ValuesAst>(&query.body);
  return values && values->rows.size() == 1 && query.ctes.empty() && query.order_by.empty() && !query.limit && !query.offset &&
         std::ranges::all_of(values->rows[0], IsPlainValue);
}

// The bytes of the constants in a plain value.
size_t ConstantBytes(const sql::ExprAst& value) {
  auto bytes = value.text.size();
  for (const auto& part : value.args) bytes += ConstantBytes(part);
  return bytes;
}

void ShiftParameters(sql::ExprAst& value, int64_t by) {
  if (value.kind == sql::ExprKind::Param) value.param_index += by;
  for (auto& part : value.args) ShiftParameters(part, by);
}

// An INSERT of one row as one of `rows` rows, each with its own parameters.
sql::StatementAst RepeatRow(const sql::StatementAst& stmt, size_t rows) {
  auto repeated = stmt;
  auto& insert = std::get<sql::InsertAst>(repeated.body);
  insert.query = std::make_shared<sql::QueryAst>(*insert.query);
  auto& values = std::get<sql::ValuesAst>(insert.query->body).rows;
  for (size_t r = 1; r < rows; ++r) {
    values.push_back(values.front());
    for (auto& value : values.back()) ShiftParameters(value, static_cast<int64_t>(r * stmt.param_count));
  }
  repeated.param_count = rows * stmt.param_count;
  return repeated;
}

// Parameter rows for one execution: exactly one positional value per placeholder.
// An empty result means bound data with zero rows, which runs nothing.
std::vector<std::vector<sql::BoundParam>> BoundParamRows(StatementState& st, const sql::StatementAst& stmt,
                                                         const std::function<bool()>& cancelled = {}) {
  if (!st.bound) {
    if (stmt.param_count > 0)
      Fail(ADBC_STATUS_INVALID_STATE, "statement has " + std::to_string(stmt.param_count) + " parameters but none are bound");
    return {{}};
  }
  PreflightSchema(&st.bound->schema);
  const auto columns = static_cast<size_t>(st.bound->schema.n_children);
  if (columns != stmt.param_count)
    Fail(ADBC_STATUS_INVALID_ARGUMENT, "statement has " + std::to_string(stmt.param_count) + " parameters but " +
                                           std::to_string(columns) + " values are bound");
  // Only Arrow null columns need the statement's expected types.
  std::vector<bool> is_na(columns, false);
  bool any_na = false;
  for (size_t c = 0; c < columns; ++c) {
    const char* format = st.bound->schema.children[c]->format;
    if (format && std::string_view(format) == "n") {
      is_na[c] = true;
      any_na = true;
    }
  }
  auto rows = ParamRows(*st.bound, {});
  if (!any_na) return rows;
  for (auto& row : rows) {
    // Each row plans the statement, and the bound data can have many.
    if (cancelled && cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
    sql::InferNullTypes(*st.connection->session, stmt, is_na, row);
  }
  return rows;
}

// The rows of a query for each row of bound parameters, one after the other. UNION ALL goes by the place of a column. But
// a statement such as SELECT * FROM read_parquet(?) can have its columns in another order for another row.
Query OneAfterTheOther(std::vector<Query> parts) {
  const auto& first = parts.front().schema();
  for (size_t part = 1; part < parts.size(); ++part) {
    const auto& schema = parts[part].schema();
    if (std::ranges::equal(first.fields, schema.fields, {}, &Field::name, &Field::name)) continue;
    std::vector<Expr> columns;
    for (const auto& wanted : first.fields) {
      const auto& name = wanted.name;
      auto field = std::ranges::find(schema.fields, name, &Field::name);
      if (field == schema.fields.end())
        field = std::ranges::find(schema.fields, detail::FoldAscii(name), [](const Field& f) { return detail::FoldAscii(f.name); });
      if (field == schema.fields.end() || schema.fields.size() != first.fields.size())
        Fail(ADBC_STATUS_INVALID_ARGUMENT, "row " + std::to_string(part + 1) + " of the bound parameters gives other columns than the first row: " +
                                               (field == schema.fields.end() ? "there is no '" + name + "'" : std::to_string(schema.fields.size()) +
                                                " and not " + std::to_string(first.fields.size())));
      columns.push_back(Col(field->name).Alias(name));
    }
    parts[part] = parts[part].Select(std::move(columns));
  }
  return detail::UnionAllInOrder(parts);
}

void ExecuteQuery(StatementState& st, ArrowArrayStream* out, int64_t* rows_affected) {
  st.InvalidateActive();
  if (rows_affected) *rows_affected = -1;
  if (out && !st.bound) st.LeaveIngest();  // An ingest has data and no result, so this call means the query.
  if (st.target_table) {
    if (out) Fail(ADBC_STATUS_INVALID_ARGUMENT, "bulk ingest does not return a result set");
    st.sql_before_ingest.reset();
    Operation operation(st, st.binding);
    const auto rows = Ingest(st, operation);
    if (rows_affected) *rows_affected = rows;
    return;
  }
  auto& session = *st.connection->session;
  int64_t affected = 0;
  bool any_count = false;
  size_t param_row_count = 0;
  // The last statement's result when it is not a query stream: built here, so that
  // nothing can fail after a DDL statement has taken effect.
  std::optional<Table> plan;
  std::optional<std::optional<int64_t>> count;
  const std::map<std::string, Query> no_tables;
  {
    Operation execution_op(st, st.executing);
    auto cancelled = [&] { return execution_op.Cancelled(); };
    if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
    // As this statement's own stream, so that StatementCancel stops only this one.
    const auto start = [&](const Query& planned, const ExecutionOptions& options = {}) {
      if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
      auto execution = StartStream(planned, *st.connection, options);
      st.SetActive(execution);
      if (cancelled()) {
        st.InvalidateActive();
        execution->CloseStream();
        Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
      }
      return execution;
    };
    if (st.sancho) {
      const auto execution = start(session.Sancho(SanchoProgram(st)));
      if (out) ExportExecution(execution, out);
      else Drain(*execution);
      return;
    }
    const auto& statements = Parsed(st);
    if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
    const auto param_rows = BoundParamRows(st, statements.back(), cancelled);
    if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
    param_row_count = param_rows.size();
    if (param_rows.empty()) {
      if (out) Fail(ADBC_STATUS_INVALID_ARGUMENT, "bound parameters have no rows");
      if (rows_affected) *rows_affected = 0;
      return;
    }
    if (out && param_rows.size() > 1 && std::holds_alternative<sql::ExplainAst>(statements.back().body))
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "EXPLAIN cannot run for several rows of bound parameters");
    if (out && param_rows.size() > 1 && ProducesRows(statements.back())) {
      // A query runs once per bound row; its results arrive in row order as one stream.
      if (statements.size() != 1)
        Fail(ADBC_STATUS_NOT_IMPLEMENTED, "a script cannot return a result set for several rows of bound parameters");
      std::vector<Query> parts;
      parts.reserve(param_rows.size());
      const int64_t exec_time_us = std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch()).count();
      for (const auto& params : param_rows) {
        if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
        parts.push_back(sql::PlanStatement(session, statements.front(), {}, params, {}, exec_time_us));
      }
      if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
      start(OneAfterTheOther(std::move(parts)));
    } else {
      std::optional<int64_t> batch_time_us;
      if (statements.size() == 1 && param_rows.size() > 1) {
        batch_time_us = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
      }
      const auto execute = [&](const sql::StatementAst& stmt, const std::vector<sql::BoundParam>& params) {
        SqlExecutionResult result;
        {
          // What a statement writes is collected inside the SQL layer. The operation cancels it there.
          result = sql::ExecuteStatement(session, stmt, no_tables, {}, params, cancelled, {}, batch_time_us);
        }
        if (result.rows_affected >= 0) {
          affected += result.rows_affected;
          any_count = true;
        }
        return result;
      };
      // Many rows for one INSERT go in together, some at a time, because most of what an INSERT costs does not depend on
      // its rows. If one of them fails, none of these is in the table yet. Then they go in one by one, so that the rows
      // before it are there, and the error is its own. That holds for tables of the session, and a session of the driver
      // has no others. A catalog of an application can fail in its commit after it has kept the rows.
      // Long texts, which would be copied, go in with few rows or alone.
      constexpr size_t kMostRows = 128, kMostText = 64 << 10;
      bool together = statements.size() == 1 && param_rows.size() > 1 && InsertsPlainRow(statements.front());
      size_t constant_text = 0;
      if (together)
        for (const auto& value : std::get<sql::ValuesAst>(std::get<sql::InsertAst>(statements.front().body).query->body).rows[0])
          constant_text += ConstantBytes(value);
      std::optional<sql::StatementAst> repeated;
      size_t repeated_rows = 0;
      for (size_t next = 0; next < param_rows.size(); ++next) {
        if (together) {
          std::vector<sql::BoundParam> all;
          size_t rows = 0, text = 0;
          for (; rows < kMostRows && next + rows < param_rows.size(); ++rows) {
            const auto& row = param_rows[next + rows];
            text += constant_text;
            for (const auto& value : row) text += value.text_val.size();
            if (text > kMostText) break;
            all.insert(all.end(), row.begin(), row.end());
          }
          if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
          if (rows > 1) {
            if (repeated_rows != rows) repeated = RepeatRow(statements.front(), rows);
            repeated_rows = rows;
            try {
              const auto result = execute(*repeated, all);
              if (out) count = result.rows_affected;
              next += rows - 1;
              continue;
            } catch (const EngineError& error) {
              if (error.code() == ErrorCode::Cancelled) throw;
              together = false;
            }
          }
        }
        const auto& params = param_rows[next];
        for (size_t i = 0; i < statements.size(); ++i) {
          if (cancelled()) Fail(ADBC_STATUS_CANCELLED, "statement was cancelled");
          const auto& stmt = statements[i];
          const bool last = i + 1 == statements.size();
          if (ProducesRows(stmt)) {
            const auto execution = start(sql::PlanStatement(session, stmt, no_tables, params, {}, batch_time_us));
            if (!(last && out)) Drain(*execution);
            continue;
          }
          if (const auto* explain = std::get_if<sql::ExplainAst>(&stmt.body); explain && explain->analyze) {
            const Query planned = sql::PlanExplained(session, stmt, no_tables, params);
            const auto execution = start(planned, {.profile = true});
            Drain(*execution);
            if (last && out) plan = sql::ExplainAnalyzeResult(planned, execution->stream->profile());
            continue;
          }
          const auto result = execute(stmt, params);
          // As DuckDB does, a statement without result rows returns a Count column: one
          // row with the affected row count when known (CREATE TABLE AS), else none.
          if (last && out) count = result.rows_affected >= 0 ? std::optional<int64_t>(result.rows_affected) : std::nullopt;
        }
      }
    }
  }
  // Several bound rows (INSERT ... VALUES (?, ?)) report one Count: their total.
  if (count && param_row_count > 1) count = any_count ? std::optional<int64_t>(affected) : std::nullopt;
  if (out) {
    if (plan) {
      ArrowArrayStream inner{};
      ExportTable(*plan, &inner);
      ExportMaterialized(inner, plan->schema(), st, out);
    } else if (count) {
      ArrowArrayStream inner{};
      ExportCount(*count, &inner);
      ExportMaterialized(inner, Schema{{{"Count", Type::Int64, false, {}}}, {}}, st, out);
    } else {
      ExportExecution(st.LoadActive(), out);
    }
  }
  if (rows_affected && any_count) *rows_affected = affected;
}

Schema ExecuteSchema(StatementState& st) {
  if (st.sancho) return st.connection->session->Sancho(SanchoProgram(st)).schema();
  const auto& statements = Parsed(st);
  const auto& stmt = statements.back();
  if (std::holds_alternative<sql::ExplainAst>(stmt.body)) return Schema{{{"plan", Type::Utf8, false, {}}}, {}};
  if (!ProducesRows(stmt)) {
    // Plan DDL and DML without running them, so an unknown table or column fails here,
    // with the bound values when there are any.
    std::vector<sql::BoundParam> params;
    if (st.bound) {
      auto rows = BoundParamRows(st, stmt);
      if (!rows.empty()) params = std::move(rows.front());
    }
    sql::ValidateStatement(*st.connection->session, stmt, params);
    return Schema{{{"Count", Type::Int64, false, {}}}, {}};
  }
  // Plan with the bound values, as execution would: several rows combine in order, so
  // a field is nullable if any row makes it so.
  std::vector<sql::BoundParam> row;
  if (st.bound) {
    auto rows = BoundParamRows(st, stmt);
    if (rows.size() > 1) {
      std::vector<Query> parts;
      parts.reserve(rows.size());
      for (const auto& params : rows) parts.push_back(sql::PlanStatement(*st.connection->session, stmt, {}, params));
      return OneAfterTheOther(std::move(parts)).schema();
    }
    if (!rows.empty()) row = std::move(rows.front());
  }
  if (row.size() < stmt.param_count) {
    auto types = sql::InferParameterTypes(*st.connection->session, stmt);
    const size_t given = row.size();
    row.resize(stmt.param_count);
    for (size_t i = given; i < row.size(); ++i) row[i].unknown = true;
    for (size_t i = 0; i < types.size(); ++i) {
      if (row[i].is_null) row[i].type = types[i].value_or(Type::Int32);
    }
  }
  return sql::PlanStatement(*st.connection->session, stmt, {}, row).schema();
}

std::optional<std::string> OptionalString(const char* value) {
  if (!value) return std::nullopt;
  return std::string(value);
}

std::string_view Required(const char* value, const char* what) {
  if (!value) Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string(what) + " must not be null");
  return value;
}

}  // namespace
}  // namespace quixote::adbc

// ----------------------------------------------------------------------------
// C entry points (hidden; exposed only through the AdbcDriver function table)
// ----------------------------------------------------------------------------

namespace {
using namespace quixote;
using namespace quixote::adbc;

AdbcStatusCode QxDatabaseNew(AdbcDatabase* database, AdbcError* error) {
  return Guard(error, [&] {
    if (!database) Fail(ADBC_STATUS_INVALID_ARGUMENT, "database is null");
    if (database->private_data) Fail(ADBC_STATUS_INVALID_STATE, "database is already initialized");
    database->private_data = new DatabaseState();
  });
}

AdbcStatusCode QxDatabaseSetOption(AdbcDatabase* database, const char* key, const char* value, AdbcError* error) {
  return Guard(error, [&] {
    auto* db = Get<DatabaseState>(database ? database->private_data : nullptr, "database");
    const auto k = Required(key, "option key");
    if (k != "uri" && k != kCpuThreads && k != kIoThreads && k != kMemoryLimit && k != kQueryMemoryLimit &&
        k != kKeptMemoryLimit)
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "unknown database option: " + std::string(k));
    std::lock_guard lock(db->mutex);
    if (db->runtime) Fail(ADBC_STATUS_INVALID_STATE, "database options must be set before AdbcDatabaseInit");
    const std::string_view v = value ? value : "";
    if (k == "uri") {
      // Driver managers pass the whole URI when they pick the driver from its scheme
      // (quixote://), so accept the scheme forms of an in-memory database.
      std::string_view rest = v;
      if (rest.substr(0, 8) == "quixote:") rest.remove_prefix(8);
      if (rest.substr(0, 2) == "//") rest.remove_prefix(2);
      if (!rest.empty() && rest != ":memory:")
        Fail(ADBC_STATUS_INVALID_ARGUMENT,
             "Quixote databases are in memory; use quixote://, quixote://:memory: or :memory:, got: " +
                 std::string(v));
    } else if (k == kCpuThreads) {
      db->cpu_threads = *ParseCount(k, v);
    } else if (k == kIoThreads) {
      db->io_threads = *ParseCount(k, v);
    } else if (k == kMemoryLimit) {
      db->memory_limit = *ParseCount(k, v);
    } else if (k == kKeptMemoryLimit) {
      db->kept_memory_limit = *ParseCount(k, v, true);
    } else {
      db->query_memory_limit = *ParseCount(k, v);
    }
  });
}

AdbcStatusCode QxDatabaseInit(AdbcDatabase* database, AdbcError* error) {
  return Guard(error, [&] {
    auto* db = Get<DatabaseState>(database ? database->private_data : nullptr, "database");
    std::lock_guard lock(db->mutex);
    if (db->runtime) Fail(ADBC_STATUS_INVALID_STATE, "database is already initialized");
    auto [options, query_limit] = db->EffectiveOptionsLocked();
    db->resolved_options = options;
    db->resolved_query_memory_limit = query_limit;
    db->runtime = Runtime::Make(options);
    // Zero where this system keeps none, whatever was asked for.
    db->resolved_options.kept_memory_limit = db->runtime->kept_memory_limit();
    db->catalog = std::make_shared<detail::DatabaseCatalog>();
  });
}

AdbcStatusCode QxDatabaseRelease(AdbcDatabase* database, AdbcError* error) {
  return Guard(error, [&] {
    auto* db = Get<DatabaseState>(database ? database->private_data : nullptr, "database");
    if (db->connections.load() > 0) Fail(ADBC_STATUS_INVALID_STATE, "database still has open connections");
    if (db->runtime) db->runtime->Close();
    delete db;
    database->private_data = nullptr;
  });
}

AdbcStatusCode QxConnectionNew(AdbcConnection* connection, AdbcError* error) {
  return Guard(error, [&] {
    if (!connection) Fail(ADBC_STATUS_INVALID_ARGUMENT, "connection is null");
    if (connection->private_data) Fail(ADBC_STATUS_INVALID_STATE, "connection is already initialized");
    connection->private_data = new ConnectionState();
  });
}

ConnectionState* Live(AdbcConnection* connection) {
  auto* conn = Get<ConnectionState>(connection ? connection->private_data : nullptr, "connection");
  if (!conn->session) Fail(ADBC_STATUS_INVALID_STATE, "connection is not initialized");
  return conn;
}

// The database's default catalog or schema, where unqualified names resolve.
std::string CurrentNamespace(ConnectionState& conn, std::string_view key) {
  auto catalog = detail::CatalogAccess::Get(*conn.session);
  return key == ADBC_CONNECTION_OPTION_CURRENT_CATALOG ? catalog->database->default_catalog()
                                                      : catalog->database->default_schema();
}

AdbcStatusCode QxConnectionSetOption(AdbcConnection* connection, const char* key, const char* value,
                                     AdbcError* error) {
  return Guard(error, [&] {
    (void)Get<ConnectionState>(connection ? connection->private_data : nullptr, "connection");
    const auto k = Required(key, "option key");
    const std::string_view v = value ? value : "";
    if (k == ADBC_CONNECTION_OPTION_AUTOCOMMIT) {
      if (v == ADBC_OPTION_VALUE_ENABLED) return;
      if (v == ADBC_OPTION_VALUE_DISABLED)
        Fail(ADBC_STATUS_NOT_IMPLEMENTED, "Quixote supports autocommit only");
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid autocommit value: " + std::string(v));
    }
    if (k == ADBC_CONNECTION_OPTION_READ_ONLY && v == ADBC_OPTION_VALUE_DISABLED) return;
    if (k == ADBC_CONNECTION_OPTION_CURRENT_CATALOG || k == ADBC_CONNECTION_OPTION_CURRENT_DB_SCHEMA) {
      // One catalog and one schema of persistent objects: naming the current one is a no-op.
      if (detail::FoldAscii(v) == detail::FoldAscii(CurrentNamespace(*Live(connection), k))) return;
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "Quixote cannot change the current catalog or schema");
    }
    Fail(ADBC_STATUS_NOT_IMPLEMENTED, "unknown connection option: " + std::string(k));
  });
}

AdbcStatusCode QxConnectionInit(AdbcConnection* connection, AdbcDatabase* database, AdbcError* error) {
  return Guard(error, [&] {
    auto* conn = Get<ConnectionState>(connection ? connection->private_data : nullptr, "connection");
    auto* db = Get<DatabaseState>(database ? database->private_data : nullptr, "database");
    if (conn->session) Fail(ADBC_STATUS_INVALID_STATE, "connection is already initialized");
    std::shared_ptr<Runtime> runtime;
    std::shared_ptr<detail::DatabaseCatalog> catalog;
    uint64_t limit;
    bool usual_limit;
    {
      std::lock_guard lock(db->mutex);
      if (!db->runtime) Fail(ADBC_STATUS_INVALID_STATE, "database is not initialized");
      runtime = db->runtime;
      catalog = db->catalog;
      limit = db->resolved_query_memory_limit;
      usual_limit = !db->query_memory_limit;
    }
    conn->session = detail::CatalogAccess::NewSession(runtime, limit, catalog);
    if (usual_limit) detail::RuntimeAccess::LetQueriesGrow(*conn->session);
    conn->query_memory_limit = limit;
#ifdef QUIXOTE_ADBC_PARQUET
    EnableParquetSql(*conn->session);
#endif
    conn->database = db;
    db->connections.fetch_add(1);
  });
}


AdbcStatusCode QxConnectionRelease(AdbcConnection* connection, AdbcError* error) {
  return Guard(error, [&] {
    auto* conn = Get<ConnectionState>(connection ? connection->private_data : nullptr, "connection");
    // The ADBC driver manager forgets the driver after this call, whatever it returns, and takes private_data for its own
    // in the next one. So open statements cannot stop a release. They keep the closed session until they are released too.
    if (conn->session) {
      ++*conn->cancel_epoch;
      conn->session->Cancel();
      conn->session->Close();
      conn->database->connections.fetch_sub(1);
    }
    connection->private_data = nullptr;
    conn->Leave();
  });
}

AdbcStatusCode QxConnectionCancel(AdbcConnection* connection, AdbcError* error) {
  return Guard(error, [&] {
    auto* conn = Live(connection);
    if (conn->busy->load() == 0) Fail(ADBC_STATUS_INVALID_STATE, "connection has no operation to cancel");
    ++*conn->cancel_epoch;  // stops binding and ingest outside the session
    conn->session->Cancel();
  });
}

AdbcStatusCode QxConnectionCommit(AdbcConnection* connection, AdbcError* error) {
  return Guard(error, [&] {
    (void)Live(connection);
    Fail(ADBC_STATUS_INVALID_STATE, "Quixote supports autocommit only");
  });
}

AdbcStatusCode QxConnectionRollback(AdbcConnection* connection, AdbcError* error) {
  return Guard(error, [&] {
    (void)Live(connection);
    Fail(ADBC_STATUS_INVALID_STATE, "Quixote supports autocommit only");
  });
}

AdbcStatusCode QxConnectionGetInfo(AdbcConnection* connection, const uint32_t* info_codes,
                                   size_t info_codes_length, ArrowArrayStream* out, AdbcError* error) {
  return Guard(error, [&] {
    (void)Live(connection);
    if (!out) Fail(ADBC_STATUS_INVALID_ARGUMENT, "output stream is null");
    GetInfo(info_codes, info_codes_length, out);
  });
}

AdbcStatusCode QxConnectionGetObjects(AdbcConnection* connection, int depth, const char* catalog,
                                      const char* db_schema, const char* table_name, const char** table_type,
                                      const char* column_name, ArrowArrayStream* out, AdbcError* error) {
  return Guard(error, [&] {
    auto* conn = Live(connection);
    if (!out) Fail(ADBC_STATUS_INVALID_ARGUMENT, "output stream is null");
    // ADBC_OBJECT_DEPTH_COLUMNS is the same value as ADBC_OBJECT_DEPTH_ALL.
    if (depth != ADBC_OBJECT_DEPTH_ALL && depth != ADBC_OBJECT_DEPTH_CATALOGS &&
        depth != ADBC_OBJECT_DEPTH_DB_SCHEMAS && depth != ADBC_OBJECT_DEPTH_TABLES)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid GetObjects depth");
    ObjectFilter filter;
    filter.depth = depth;
    filter.catalog = OptionalString(catalog);
    filter.db_schema = OptionalString(db_schema);
    filter.table_name = OptionalString(table_name);
    filter.column_name = OptionalString(column_name);
    if (table_type) {
      filter.table_types.emplace();
      for (auto** t = table_type; *t; ++t) filter.table_types->emplace_back(*t);
    }
    GetObjects(*conn->session, filter, out);
  });
}

AdbcStatusCode QxConnectionGetTableSchema(AdbcConnection* connection, const char* catalog, const char* db_schema,
                                          const char* table_name, ArrowSchema* schema, AdbcError* error) {
  return Guard(error, [&] {
    auto* conn = Live(connection);
    const auto name = Required(table_name, "table_name");
    if (!schema) Fail(ADBC_STATUS_INVALID_ARGUMENT, "output schema is null");
    const Busy busy(*conn);
    const auto found = detail::ActiveStatement::Plan(*conn->session, [&](const detail::ActiveStatement& statement) {
      if (busy.Cancelled()) Fail(ADBC_STATUS_CANCELLED, "table lookup was cancelled");
      const auto snapshot = detail::CatalogAccess::Get(*conn->session)->Snapshot();
      const auto folded_name = detail::FoldAscii(name);
      const auto folded_catalog = catalog ? detail::FoldAscii(catalog) : std::string{};
      const auto find = [&](const detail::DatabaseCatalog::Version& ver, bool is_temp) -> std::optional<Schema> {
        const auto& db = is_temp ? snapshot.temp_catalog : snapshot.main_catalog;
        if (catalog && detail::FoldAscii(db->default_catalog()) != folded_catalog) return {};
        auto it = ver->end();
        if (catalog && !db_schema) {
          // A catalog alone can match a table in any of its schemas.
          it = std::ranges::find_if(*ver, [&](const auto& entry) { return entry.first.second == folded_name; });
        } else {
          it = ver->find({detail::FoldAscii(db_schema ? db_schema : db->default_schema()), folded_name});
        }
        if (it == ver->end()) return {};
        const auto& obj = it->second;
        if (obj.kind() != CatalogObjectKind::View) return obj.table_schema();
        return sql::ResolveCatalogObjectSchema(*conn->session, statement, snapshot, obj, is_temp);
      };
      auto table = find(snapshot.temp, true);
      if (!table) table = find(snapshot.main, false);
      if (!table) Fail(ADBC_STATUS_NOT_FOUND, "table not found: " + std::string(name));
      return *table;
    });
    detail::interop::WriteSchema(found, schema);
  });
}

AdbcStatusCode QxConnectionGetTableTypes(AdbcConnection* connection, ArrowArrayStream* out, AdbcError* error) {
  return Guard(error, [&] {
    (void)Live(connection);
    if (!out) Fail(ADBC_STATUS_INVALID_ARGUMENT, "output stream is null");
    GetTableTypes(out);
  });
}

AdbcStatusCode QxConnectionReadPartition(AdbcConnection*, const uint8_t*, size_t, ArrowArrayStream*,
                                         AdbcError* error) {
  SetError(error, ADBC_STATUS_NOT_IMPLEMENTED, "partitioned results are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

AdbcStatusCode QxStatementNew(AdbcConnection* connection, AdbcStatement* statement, AdbcError* error) {
  return Guard(error, [&] {
    auto* conn = Live(connection);
    if (!statement) Fail(ADBC_STATUS_INVALID_ARGUMENT, "statement is null");
    if (statement->private_data) Fail(ADBC_STATUS_INVALID_STATE, "statement is already initialized");
    auto st = std::make_unique<StatementState>();
    st->connection = conn;
    statement->private_data = st.release();
    conn->users.fetch_add(1);
  });
}

StatementState* LiveStatement(AdbcStatement* statement) {
  return Get<StatementState>(statement ? statement->private_data : nullptr, "statement");
}

AdbcStatusCode QxStatementRelease(AdbcStatement* statement, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    st->InvalidateActive();
    auto* conn = st->connection;
    delete st;
    statement->private_data = nullptr;
    conn->Leave();
  });
}

AdbcStatusCode QxStatementSetSqlQuery(AdbcStatement* statement, const char* query, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    st->sql = std::string(Required(query, "query"));
    st->prepared.reset();
    st->sql_before_ingest.reset();
    st->target_table.reset();
    st->bound.reset();  // bindings belong to the previous query
  });
}

AdbcStatusCode QxStatementPrepare(AdbcStatement* statement, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    std::lock_guard lock(st->connection->mutex);
    st->InvalidateActive();
    if (st->target_table) return;
    st->prepared.reset();
    if (st->sancho) CheckSancho(*st);
    else (void)Parsed(*st);
  });
}

AdbcStatusCode QxStatementExecuteQuery(AdbcStatement* statement, ArrowArrayStream* out, int64_t* rows_affected,
                                       AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    std::lock_guard lock(st->connection->mutex);
    ExecuteQuery(*st, out, rows_affected);
  });
}

AdbcStatusCode QxStatementExecuteSchema(AdbcStatement* statement, ArrowSchema* schema, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    if (!schema) Fail(ADBC_STATUS_INVALID_ARGUMENT, "output schema is null");
    std::lock_guard lock(st->connection->mutex);
    st->InvalidateActive();
    const Operation operation(*st, st->executing);
    const auto result = ExecuteSchema(*st);
    operation.Check();  // A cancel can come while the text is parsed, or between two passes of planning.
    detail::interop::WriteSchema(result, schema);
  });
}

AdbcStatusCode QxStatementGetParameterSchema(AdbcStatement* statement, ArrowSchema* schema, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    if (!schema) Fail(ADBC_STATUS_INVALID_ARGUMENT, "output schema is null");
    std::lock_guard lock(st->connection->mutex);
    std::vector<std::optional<Type>> types;
    const Operation operation(*st, st->executing);
    if (st->sancho) (void)SanchoProgram(*st);
    else types = sql::InferParameterTypes(*st->connection->session, Parsed(*st).back());
    operation.Check();
    ArrowSchemaInit(schema);
    if (ArrowSchemaSetTypeStruct(schema, static_cast<int64_t>(types.size())) != NANOARROW_OK) {
      schema->release(schema);
      Fail(ADBC_STATUS_INTERNAL, "out of memory");
    }
    for (size_t i = 0; i < types.size(); ++i) {
      auto* child = schema->children[i];
      if (types[i]) {
        ArrowSchema one{};
        detail::interop::WriteSchema(Schema{{{"", *types[i], true, {}}}, {}}, &one);
        schema->children[i]->release(schema->children[i]);
        std::memcpy(child, one.children[0], sizeof(ArrowSchema));
        one.children[0]->release = nullptr;
        one.release(&one);
      } else if (ArrowSchemaSetType(child, NANOARROW_TYPE_NA) != NANOARROW_OK) {
        schema->release(schema);
        Fail(ADBC_STATUS_INTERNAL, "out of memory");
      }
      if (ArrowSchemaSetName(child, "") != NANOARROW_OK) {
        schema->release(schema);
        Fail(ADBC_STATUS_INTERNAL, "out of memory");
      }
    }
  });
}

bool IsStruct(const ArrowSchema& schema) { return schema.format && std::string_view(schema.format) == "+s"; }

AdbcStatusCode QxStatementBind(AdbcStatement* statement, ArrowArray* values, ArrowSchema* schema, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    const BindingGuard guard{*st};
    if (!values || !schema || !values->release || !schema->release)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, "bound array and schema must be valid");
    if (!IsStruct(*schema)) Fail(ADBC_STATUS_INVALID_ARGUMENT, "bound values must be a struct (record batch) array");
    auto data = std::make_unique<BoundData>();
    data->batches.reserve(1);
    if (detail::interop::NeedsNormalize(schema)) {
      // Views, fixed-size binary, float16 and dictionaries bind as the engine stores them.
      // NormalizeArray takes the caller's array only once it has converted every column.
      detail::interop::Owned<ArrowSchema> normalized;
      detail::interop::NormalizeSchema(schema, &normalized.value);
      ArrowArray converted{};
      detail::interop::NormalizeLimits limits;
      limits.max_bytes = st->connection->query_memory_limit;
      detail::interop::NormalizeArray(schema, &normalized.value, values, &converted, limits);
      schema->release(schema);
      normalized.MoveTo(&data->schema);
      data->batches.push_back(converted);
      st->bound = std::move(data);
      return;
    }
    // Take ownership only after every allocation above has succeeded.
    data->schema = *schema;
    schema->release = nullptr;
    data->batches.push_back(*values);
    values->release = nullptr;
    st->bound = std::move(data);
  });
}

AdbcStatusCode QxStatementBindStream(AdbcStatement* statement, ArrowArrayStream* stream, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    const BindingGuard guard{*st};
    if (!stream || !stream->release) Fail(ADBC_STATUS_INVALID_ARGUMENT, "bound stream must be valid");
    // The driver owns the stream from here on, and drains it on this thread: a stream
    // from another connection to the same database cannot be pulled inside the runtime.
    struct StreamOwner {
      ArrowArrayStream* value;
      ~StreamOwner() { if (value->release) value->release(value); }
    } owner{stream};
    Operation operation(*st, st->binding);
    auto data = std::make_unique<BoundData>();
    ArrowError view_error;
    ArrayViewOwner view;
    ReferencedBytes referenced;
    auto check = [&](int code) {
      if (code == 0) return;
      const char* message = stream->get_last_error ? stream->get_last_error(stream) : nullptr;
      Fail(code == ECANCELED ? ADBC_STATUS_CANCELLED : ADBC_STATUS_IO,
           std::string("bound stream failed: ") + (message ? message : std::strerror(code)));
    };
    check(stream->get_schema(stream, &data->schema));
    PreflightSchema(&data->schema);
    if (!IsStruct(data->schema)) Fail(ADBC_STATUS_INVALID_ARGUMENT, "bound stream must produce struct arrays");
    if (ArrowArrayViewInitFromSchema(&view.value, &data->schema, &view_error) != NANOARROW_OK)
      Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string("invalid bound schema: ") + view_error.message);
    for (;;) {
      if (operation.Cancelled()) Fail(ADBC_STATUS_CANCELLED, "binding was cancelled");
      ArrowArray batch{};
      check(stream->get_next(stream, &batch));
      if (!batch.release) break;
      try {
        data->batches.push_back(batch);
      } catch (...) {
        batch.release(&batch);
        throw;
      }
      // Preflight structure before nanoarrow dereferences buffer or child pointers.
      PreflightArray(view.value, &data->batches.back());
      // Buffered input counts against the query memory limit, as a query's would.
      if (ArrowArrayViewSetArrayMinimal(&view.value, &data->batches.back(), &view_error) != NANOARROW_OK)
        Fail(ADBC_STATUS_INVALID_ARGUMENT, std::string("invalid bound array: ") + view_error.message);
      referenced.Add(view.value, data->batches.back());
      if (referenced.total() > st->connection->query_memory_limit)
        Fail(ADBC_STATUS_INTERNAL, "bound stream exceeds the query memory limit of " +
                                       std::to_string(st->connection->query_memory_limit) + " bytes");
    }
    uint64_t bytes = referenced.total();
    if (operation.Cancelled()) Fail(ADBC_STATUS_CANCELLED, "binding was cancelled");
    if (detail::interop::NeedsNormalize(&data->schema)) {
      // Converted storage counts against the same limit as the buffered input it expands.
      detail::interop::Owned<ArrowSchema> normalized;
      detail::interop::NormalizeSchema(&data->schema, &normalized.value);
      detail::interop::NormalizeLimits limits;
      limits.cancelled = [&] { return operation.Cancelled(); };
      for (auto& batch : data->batches) {
        limits.max_bytes = st->connection->query_memory_limit - bytes;
        ArrowArray converted{};
        try {
          bytes += detail::interop::NormalizeArray(&data->schema, &normalized.value, &batch, &converted, limits);
        } catch (const EngineError& e) {
          if (e.code() == ErrorCode::Cancelled) Fail(ADBC_STATUS_CANCELLED, "binding was cancelled");
          if (e.code() == ErrorCode::ResourceLimit)
            Fail(ADBC_STATUS_INTERNAL, "bound stream exceeds the query memory limit of " +
                                           std::to_string(st->connection->query_memory_limit) + " bytes");
          throw;
        }
        batch = converted;  // the converted array owns the original
      }
      data->schema.release(&data->schema);
      normalized.MoveTo(&data->schema);
      if (operation.Cancelled()) Fail(ADBC_STATUS_CANCELLED, "binding was cancelled");
    }
    st->bound = std::move(data);
  });
}

AdbcStatusCode QxStatementSetOption(AdbcStatement* statement, const char* key, const char* value, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    const auto k = Required(key, "option key");
    if (k == ADBC_INGEST_OPTION_TARGET_TABLE) {
      st->target_table = std::string(Required(value, "target table"));
      if (st->sql) st->sql_before_ingest = std::move(st->sql);
      st->sql.reset();
      st->prepared.reset();
    } else if (k == ADBC_INGEST_OPTION_TARGET_CATALOG) {
      st->target_catalog = OptionalString(value);
    } else if (k == ADBC_INGEST_OPTION_TARGET_DB_SCHEMA) {
      st->target_schema = OptionalString(value);
    } else if (k == ADBC_INGEST_OPTION_TEMPORARY) {
      const std::string_view v = Required(value, "temporary");
      if (v == ADBC_OPTION_VALUE_ENABLED) st->temporary = true;
      else if (v == ADBC_OPTION_VALUE_DISABLED) st->temporary = false;
      else Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid temporary value: " + std::string(v));
    } else if (k == ADBC_INGEST_OPTION_MODE) {
      const std::string_view v = Required(value, "ingest mode");
      if (v == ADBC_INGEST_OPTION_MODE_CREATE) st->mode = IngestMode::Create;
      else if (v == ADBC_INGEST_OPTION_MODE_APPEND) st->mode = IngestMode::Append;
      else if (v == ADBC_INGEST_OPTION_MODE_REPLACE) st->mode = IngestMode::Replace;
      else if (v == ADBC_INGEST_OPTION_MODE_CREATE_APPEND) st->mode = IngestMode::CreateAppend;
      else Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid ingest mode: " + std::string(v));
    } else if (k == kStatementLanguage) {
      const std::string_view v = Required(value, "language");
      if (v != "sql" && v != "sancho") Fail(ADBC_STATUS_INVALID_ARGUMENT, "invalid language: " + std::string(v) + "; it is sql or sancho");
      st->sancho = v == "sancho";
      st->prepared.reset();
    } else {
      Fail(ADBC_STATUS_NOT_IMPLEMENTED, "unknown statement option: " + std::string(k));
    }
  });
}

AdbcStatusCode QxStatementExecutePartitions(AdbcStatement*, ArrowSchema*, AdbcPartitions*, int64_t*,
                                            AdbcError* error) {
  SetError(error, ADBC_STATUS_NOT_IMPLEMENTED, "partitioned execution is not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

AdbcStatusCode QxStatementSetSubstraitPlan(AdbcStatement*, const uint8_t*, size_t, AdbcError* error) {
  SetError(error, ADBC_STATUS_NOT_IMPLEMENTED, "Substrait plans are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

AdbcStatusCode QxStatementCancel(AdbcStatement* statement, AdbcError* error) {
  return Guard(error, [&] {
    auto* st = LiveStatement(statement);
    bool cancelled = false;
    // Set cancel_requested before inspecting active, so ExecuteQuery cannot publish a
    // new stream without seeing it.
    if (st->executing) {
      st->cancel_requested = true;
      cancelled = true;
    }
    if (cancelled || st->binding) {
      detail::CancelledTokens to_tell;
      {
        std::lock_guard lock(st->active_mutex);
        if (st->planning) st->planning->Cancel(to_tell);
      }
      to_tell.Tell();
    }
    // An unfinished result stream (or synchronous query) of this statement only.
    if (auto active = st->LoadActive(); active && !active->done) {
      active->Invalidate();
      cancelled = true;
    }
    if (st->binding) {
      st->cancel_requested = true;  // checked before bound data or ingest is published
      cancelled = true;
    }
    if (!cancelled) Fail(ADBC_STATUS_INVALID_STATE, "statement has no operation to cancel");
  });
}

// --- ADBC 1.1 additions ----------------------------------------------------

int ErrorGetDetailCount(const AdbcError*) { return 0; }
AdbcErrorDetail ErrorGetDetail(const AdbcError*, int) { return {nullptr, nullptr, 0}; }

const AdbcError* ErrorFromArrayStream(ArrowArrayStream* stream, AdbcStatusCode* status) {
  if (!stream || stream->release != StreamRelease || !stream->private_data) return nullptr;
  auto& e = StreamExecution(stream);
  if (!e.last_error.release) return nullptr;
  if (status) *status = e.last_status;
  return &e.last_error;
}

template <class Handle>
AdbcStatusCode OptionNotFound(Handle* handle, const char* key, AdbcError* error) {
  return Guard(error, [&] {
    if (!handle || !handle->private_data) Fail(ADBC_STATUS_INVALID_STATE, "handle is not initialized");
    Fail(ADBC_STATUS_NOT_FOUND, "unknown option: " + std::string(key ? key : "(null)"));
  });
}

uint64_t DatabaseNumericOption(DatabaseState& db, std::string_view key) {
  std::lock_guard lock(db.mutex);
  auto [options, query_limit] = db.EffectiveOptionsLocked();
  if (key == kCpuThreads) return options.cpu_threads;
  if (key == kIoThreads) return options.io_threads;
  if (key == kMemoryLimit) return options.memory_limit;
  if (key == kQueryMemoryLimit) return query_limit;
  if (key == kKeptMemoryLimit) return *options.kept_memory_limit;
  Fail(ADBC_STATUS_NOT_FOUND, "unknown option: " + std::string(key));
}

AdbcStatusCode QxDatabaseGetOption(AdbcDatabase* d, const char* key, char* value, size_t* length, AdbcError* e) {
  return Guard(e, [&] {
    auto* db = Get<DatabaseState>(d ? d->private_data : nullptr, "database");
    if (!key || !length) Fail(ADBC_STATUS_INVALID_ARGUMENT, "option key and length must not be null");
    const std::string text = std::to_string(DatabaseNumericOption(*db, key));
    const size_t needed = text.size() + 1;
    if (value && *length >= needed) std::memcpy(value, text.c_str(), needed);
    *length = needed;
  });
}
AdbcStatusCode QxDatabaseGetOptionBytes(AdbcDatabase* d, const char* key, uint8_t*, size_t*, AdbcError* e) {
  return OptionNotFound(d, key, e);
}
AdbcStatusCode QxDatabaseGetOptionInt(AdbcDatabase* d, const char* key, int64_t* value, AdbcError* e) {
  return Guard(e, [&] {
    auto* db = Get<DatabaseState>(d ? d->private_data : nullptr, "database");
    if (!key || !value) Fail(ADBC_STATUS_INVALID_ARGUMENT, "option key and value must not be null");
    const uint64_t raw = DatabaseNumericOption(*db, key);
    if (raw > static_cast<uint64_t>(std::numeric_limits<int64_t>::max()))
      Fail(ADBC_STATUS_INVALID_STATE, std::string(key) + " exceeds int64");
    *value = static_cast<int64_t>(raw);
  });
}
AdbcStatusCode QxDatabaseGetOptionDouble(AdbcDatabase* d, const char* key, double*, AdbcError* e) {
  return OptionNotFound(d, key, e);
}
AdbcStatusCode QxDatabaseSetOptionBytes(AdbcDatabase*, const char*, const uint8_t*, size_t, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "binary database options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxDatabaseSetOptionInt(AdbcDatabase* d, const char* key, int64_t value, AdbcError* e) {
  char text[24];  // formatted without allocating, so nothing can throw outside the C boundary
  std::snprintf(text, sizeof(text), "%lld", static_cast<long long>(value));
  return QxDatabaseSetOption(d, key, text, e);
}
AdbcStatusCode QxDatabaseSetOptionDouble(AdbcDatabase*, const char*, double, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "floating-point database options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

AdbcStatusCode QxConnectionGetOption(AdbcConnection* c, const char* key, char* value, size_t* length,
                                     AdbcError* error) {
  return Guard(error, [&] {
    (void)Get<ConnectionState>(c ? c->private_data : nullptr, "connection");
    if (!key || !length) Fail(ADBC_STATUS_INVALID_ARGUMENT, "option key and length must not be null");
    const std::string_view k = key;
    std::string text;
    if (k == ADBC_CONNECTION_OPTION_AUTOCOMMIT) {
      text = ADBC_OPTION_VALUE_ENABLED;
    } else if (k == ADBC_CONNECTION_OPTION_CURRENT_CATALOG || k == ADBC_CONNECTION_OPTION_CURRENT_DB_SCHEMA) {
      text = CurrentNamespace(*Live(c), k);
    } else {
      Fail(ADBC_STATUS_NOT_FOUND, "unknown option: " + std::string(key));
    }
    const size_t needed = text.size() + 1;
    if (value && *length >= needed) std::memcpy(value, text.c_str(), needed);
    *length = needed;
  });
}
AdbcStatusCode QxConnectionGetOptionBytes(AdbcConnection* c, const char* key, uint8_t*, size_t*, AdbcError* e) {
  return OptionNotFound(c, key, e);
}
AdbcStatusCode QxConnectionGetOptionInt(AdbcConnection* c, const char* key, int64_t*, AdbcError* e) {
  return OptionNotFound(c, key, e);
}
AdbcStatusCode QxConnectionGetOptionDouble(AdbcConnection* c, const char* key, double*, AdbcError* e) {
  return OptionNotFound(c, key, e);
}
AdbcStatusCode QxConnectionSetOptionBytes(AdbcConnection*, const char*, const uint8_t*, size_t, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "binary connection options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxConnectionSetOptionInt(AdbcConnection*, const char*, int64_t, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "integer connection options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxConnectionSetOptionDouble(AdbcConnection*, const char*, double, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "floating-point connection options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxConnectionGetStatistics(AdbcConnection*, const char*, const char*, const char*, char,
                                         ArrowArrayStream*, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "statistics are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxConnectionGetStatisticNames(AdbcConnection*, ArrowArrayStream*, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "statistics are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

AdbcStatusCode QxStatementGetOption(AdbcStatement* s, const char* key, char*, size_t*, AdbcError* e) {
  return OptionNotFound(s, key, e);
}
AdbcStatusCode QxStatementGetOptionBytes(AdbcStatement* s, const char* key, uint8_t*, size_t*, AdbcError* e) {
  return OptionNotFound(s, key, e);
}
AdbcStatusCode QxStatementGetOptionInt(AdbcStatement* s, const char* key, int64_t*, AdbcError* e) {
  return OptionNotFound(s, key, e);
}
AdbcStatusCode QxStatementGetOptionDouble(AdbcStatement* s, const char* key, double*, AdbcError* e) {
  return OptionNotFound(s, key, e);
}
AdbcStatusCode QxStatementSetOptionBytes(AdbcStatement*, const char*, const uint8_t*, size_t, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "binary statement options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxStatementSetOptionInt(AdbcStatement*, const char*, int64_t, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "integer statement options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}
AdbcStatusCode QxStatementSetOptionDouble(AdbcStatement*, const char*, double, AdbcError* e) {
  SetError(e, ADBC_STATUS_NOT_IMPLEMENTED, "floating-point statement options are not supported");
  return ADBC_STATUS_NOT_IMPLEMENTED;
}

AdbcStatusCode DriverRelease(AdbcDriver* driver, AdbcError*) {
  if (driver) driver->release = nullptr;
  return ADBC_STATUS_OK;
}

}  // namespace

extern "C" AdbcStatusCode QuixoteAdbcDriverInit(int version, void* raw_driver, AdbcError* error) {
  if (version != ADBC_VERSION_1_0_0 && version != ADBC_VERSION_1_1_0) {
    SetError(error, ADBC_STATUS_NOT_IMPLEMENTED, "only ADBC 1.0.0 and 1.1.0 are supported");
    return ADBC_STATUS_NOT_IMPLEMENTED;
  }
  if (!raw_driver) {
    SetError(error, ADBC_STATUS_INVALID_ARGUMENT, "driver is null");
    return ADBC_STATUS_INVALID_ARGUMENT;
  }
  // Write only the bytes the caller's version defines.
  const size_t size = version == ADBC_VERSION_1_1_0 ? ADBC_DRIVER_1_1_0_SIZE : ADBC_DRIVER_1_0_0_SIZE;
  AdbcDriver driver;
  std::memset(&driver, 0, sizeof(driver));
  driver.release = DriverRelease;
  driver.DatabaseInit = QxDatabaseInit;
  driver.DatabaseNew = QxDatabaseNew;
  driver.DatabaseSetOption = QxDatabaseSetOption;
  driver.DatabaseRelease = QxDatabaseRelease;
  driver.ConnectionCommit = QxConnectionCommit;
  driver.ConnectionGetInfo = QxConnectionGetInfo;
  driver.ConnectionGetObjects = QxConnectionGetObjects;
  driver.ConnectionGetTableSchema = QxConnectionGetTableSchema;
  driver.ConnectionGetTableTypes = QxConnectionGetTableTypes;
  driver.ConnectionInit = QxConnectionInit;
  driver.ConnectionNew = QxConnectionNew;
  driver.ConnectionSetOption = QxConnectionSetOption;
  driver.ConnectionReadPartition = QxConnectionReadPartition;
  driver.ConnectionRelease = QxConnectionRelease;
  driver.ConnectionRollback = QxConnectionRollback;
  driver.StatementBind = QxStatementBind;
  driver.StatementBindStream = QxStatementBindStream;
  driver.StatementExecuteQuery = QxStatementExecuteQuery;
  driver.StatementExecutePartitions = QxStatementExecutePartitions;
  driver.StatementGetParameterSchema = QxStatementGetParameterSchema;
  driver.StatementNew = QxStatementNew;
  driver.StatementPrepare = QxStatementPrepare;
  driver.StatementRelease = QxStatementRelease;
  driver.StatementSetOption = QxStatementSetOption;
  driver.StatementSetSqlQuery = QxStatementSetSqlQuery;
  driver.StatementSetSubstraitPlan = QxStatementSetSubstraitPlan;
  if (version == ADBC_VERSION_1_1_0) {
    driver.ErrorGetDetailCount = ErrorGetDetailCount;
    driver.ErrorGetDetail = ErrorGetDetail;
    driver.ErrorFromArrayStream = ErrorFromArrayStream;
    driver.DatabaseGetOption = QxDatabaseGetOption;
    driver.DatabaseGetOptionBytes = QxDatabaseGetOptionBytes;
    driver.DatabaseGetOptionDouble = QxDatabaseGetOptionDouble;
    driver.DatabaseGetOptionInt = QxDatabaseGetOptionInt;
    driver.DatabaseSetOptionBytes = QxDatabaseSetOptionBytes;
    driver.DatabaseSetOptionDouble = QxDatabaseSetOptionDouble;
    driver.DatabaseSetOptionInt = QxDatabaseSetOptionInt;
    driver.ConnectionCancel = QxConnectionCancel;
    driver.ConnectionGetOption = QxConnectionGetOption;
    driver.ConnectionGetOptionBytes = QxConnectionGetOptionBytes;
    driver.ConnectionGetOptionDouble = QxConnectionGetOptionDouble;
    driver.ConnectionGetOptionInt = QxConnectionGetOptionInt;
    driver.ConnectionGetStatistics = QxConnectionGetStatistics;
    driver.ConnectionGetStatisticNames = QxConnectionGetStatisticNames;
    driver.ConnectionSetOptionBytes = QxConnectionSetOptionBytes;
    driver.ConnectionSetOptionDouble = QxConnectionSetOptionDouble;
    driver.ConnectionSetOptionInt = QxConnectionSetOptionInt;
    driver.StatementCancel = QxStatementCancel;
    driver.StatementExecuteSchema = QxStatementExecuteSchema;
    driver.StatementGetOption = QxStatementGetOption;
    driver.StatementGetOptionBytes = QxStatementGetOptionBytes;
    driver.StatementGetOptionDouble = QxStatementGetOptionDouble;
    driver.StatementGetOptionInt = QxStatementGetOptionInt;
    driver.StatementSetOptionBytes = QxStatementSetOptionBytes;
    driver.StatementSetOptionDouble = QxStatementSetOptionDouble;
    driver.StatementSetOptionInt = QxStatementSetOptionInt;
  }
  std::memcpy(raw_driver, &driver, size);
  return ADBC_STATUS_OK;
}
