// SPDX-License-Identifier: MIT
#include "internal.h"
#include "memory.h"
#include "table_source.h"
#include "quixote/query.h"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <mutex>
#include <optional>
#include <ranges>
#include <vector>

namespace quixote::detail::interop {
namespace {
ErrorCode ImportedError(int code) {
  switch (code) {
    case EINVAL: return ErrorCode::Invalid;
    case ENOMEM: return ErrorCode::ResourceLimit;
    case ECANCELED: return ErrorCode::Cancelled;
    case ENOSYS: return ErrorCode::NotImplemented;
    default: return ErrorCode::IO;
  }
}
void CheckStreamCall(ArrowArrayStream* stream, int code) {
  if (code == 0) return;
  const char* message = stream->get_last_error ? stream->get_last_error(stream) : nullptr;
  throw EngineError(ImportedError(code), message ? message : "Arrow stream callback failed");
}
// A batch with some of the columns of `whole`. Its release gives back all of them.
void TakeColumns(const ArrowSchema& schema, std::span<const std::size_t> columns, Owned<ArrowArray>& whole, Owned<ArrowArray>& part) {
  struct Part {
    Owned<ArrowArray> whole;
    std::vector<ArrowArray*> columns;
  };
  if (!whole.value.release || whole.value.n_children != schema.n_children || (whole.value.n_children && !whole.value.children))
    throw EngineError(ErrorCode::Invalid, "invalid or released Arrow array");
  auto state = std::make_unique<Part>();
  for (const auto c : columns) state->columns.push_back(whole.value.children[c]);
  part.value = whole.value;
  part.value.n_children = static_cast<int64_t>(state->columns.size());
  part.value.children = state->columns.data();
  part.value.release = [](ArrowArray* array) {
    array->release = nullptr;
    delete static_cast<Part*>(array->private_data);
  };
  whole.MoveTo(&state->whole.value);
  part.value.private_data = state.release();
}
class ImportedStream final : public BatchSource, public UncheckedReads {
 public:
  // With `places`, it reads only the columns there, and `schema` has only these.
  ImportedStream(Schema schema, Owned<ArrowSchema>& given, std::optional<std::vector<std::size_t>> places = {})
      : schema_(std::move(schema)), columns_(std::move(places)) {
    given.MoveTo(&c_schema.value);
    FindSchemas();
  }
  // Reads some columns of the stream that another object has got.
  ImportedStream(ImportedStream& whole, std::span<const std::size_t> columns)
      : schema_(ScanRequest{{columns.begin(), columns.end()}, {}}.Project(whole.schema_)), columns_(std::in_place, columns.begin(), columns.end()) {
    if (whole.columns_)
      for (auto& c : *columns_) c = (*whole.columns_)[c];
    std::lock_guard lock(whole.mutex_);
    cancelled_ = whole.cancelled_.load();
    if (whole.c_schema.value.release) whole.c_schema.MoveTo(&c_schema.value);
    if (whole.stream.value.release) whole.stream.MoveTo(&stream.value);
    FindSchemas();
  }
  bool has_columns() const { return c_schema.value.release && !std::strcmp(c_schema.value.format, "+s"); }
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    // Only get_next is code of the application here. What the stream lets go of at its end is released once the query
    // knows of the end.
    const ApplicationCall engine(false);
    // Declared first, so that they release after mutex_ is unlocked.
    Detached detached;
    Owned<ArrowArray> next, part;
    std::shared_ptr<const void> owner;
    std::lock_guard lock(mutex_);
    // A cancel that arrives while this call holds the stream leaves the
    // release to it. Clearing reading_ before the last look at cancelled_
    // means that either this call sees the cancel or the cancel sees that
    // this call is done.
    reading_ = true;
    struct Leave {
      ImportedStream& source;
      Detached& detached;
      ~Leave() {
        source.reading_ = false;
        if (source.cancelled_) source.Detach(detached);
      }
    } leave{*this, detached};
    if (error_) std::rethrow_exception(error_);
    if (cancelled_) throw EngineError(ErrorCode::Cancelled, "input stream cancelled");
    if (!stream.value.release) return {};
    try {
      const int code = [&] {
        const ApplicationCall call;
        return stream.value.get_next(&stream.value, &next.value);
      }();
      CheckStreamCall(&stream.value, code);
      if (cancelled_) throw EngineError(ErrorCode::Cancelled, "input stream cancelled");
      if (!next.value.release) { Detach(detached); return {}; }
      if (!columns_) return ReadArray(&c_schema.value, &next.value, &owner, check_);
      TakeColumns(c_schema.value, *columns_, next, part);
      auto part_schema = c_schema.value;  // Not an owner.
      part_schema.n_children = static_cast<int64_t>(schemas_.size());
      part_schema.children = schemas_.data();
      return ReadArray(&part_schema, &part.value, &owner, check_);
    } catch (...) {
      error_ = std::current_exception();
      Detach(detached);
      throw;
    }
  }
  void RequestCancel() noexcept override {
    cancelled_ = true;
    // C Stream offers no interruption callback. Never release during get_next.
    // An active Next() releases when it leaves. Otherwise no call holds the
    // stream for longer than it takes to return, and a cancelled query never
    // calls Next() again, so the release has to happen here.
    if (reading_) return;
    Detached detached;
    try {
      std::lock_guard lock(mutex_);
      Detach(detached);
    } catch (...) {}
  }
  void LeaveCheckToReader() noexcept override { check_ = false; }
  Owned<ArrowSchema> c_schema;
  Owned<ArrowArrayStream> stream;
 private:
  // The producer's release callbacks are host code and may cancel the
  // session, which calls RequestCancel() again. So the stream and its schema
  // are taken out under mutex_ and released by this object's destructor,
  // after the caller has unlocked.
  struct Detached {
    // Members are destroyed in reverse order: the stream first.
    Owned<ArrowSchema> schema;
    Owned<ArrowArrayStream> stream;
  };
  void Detach(Detached& out) noexcept {
    if (stream.value.release) stream.MoveTo(&out.stream.value);
    if (c_schema.value.release) c_schema.MoveTo(&out.schema.value);
  }
  void FindSchemas() {
    if (columns_)
      for (const auto c : *columns_) schemas_.push_back(c_schema.value.release ? c_schema.value.children[c] : nullptr);
  }
  const Schema schema_;
  std::optional<std::vector<std::size_t>> columns_;  // All, if there is no list.
  std::vector<ArrowSchema*> schemas_;                // Of the columns in it.
  bool check_ = true;  // Only the reader uses it.
  std::mutex mutex_;
  std::atomic<bool> cancelled_{false};
  // Set while Next() holds mutex_.
  std::atomic<bool> reading_{false};
  std::exception_ptr error_;
};

struct LastError {
  int code = 0;
  std::string owned;
  const char* fallback = nullptr;
  void Clear() noexcept { code = 0; owned.clear(); fallback = nullptr; }
  const char* text() const noexcept { return code ? (fallback ? fallback : owned.c_str()) : nullptr; }
  void Message(int value, const char* message) noexcept {
    code = value;
    try { owned = message; fallback = nullptr; }
    catch (...) { fallback = "Quixote stream failed; diagnostic allocation failed"; }
  }
  int Capture() noexcept {
    try { throw; }
    catch (const EngineError& e) {
      int value = EIO;
      switch (e.code()) {
        case ErrorCode::Invalid: case ErrorCode::Type: value = EINVAL; break;
        case ErrorCode::ResourceLimit: value = ENOMEM; break;
        case ErrorCode::Cancelled: value = ECANCELED; break;
        case ErrorCode::NotImplemented: value = ENOSYS; break;
        case ErrorCode::IO: case ErrorCode::Internal: break;
      }
      Message(value, e.what());
    } catch (const std::bad_alloc& e) { Message(ENOMEM, e.what()); }
      catch (const std::exception& e) { Message(EIO, e.what()); }
      catch (...) { Message(EIO, "unknown native exception"); }
    return code;
  }
};
struct ExportedStream {
  explicit ExportedStream(ResultStream value) : schema(value.schema()), query(std::move(value)) {}
  explicit ExportedStream(Table value) : schema(value.schema()), table(std::move(value)) {}
  Schema schema;
  std::optional<ResultStream> query;
  std::optional<Table> table;
  std::size_t index = 0;
  bool finished = false;
  LastError last;
  LastError terminal;
  std::optional<Batch> Next() {
    if (finished) return {};
    if (query) return query->Next();
    if (index == table->batches().size()) return {};
    return table->batches()[index++];
  }
  // This can be within a call of get_next by the engine, which then has to hear of the end or the error first.
  void Drop() noexcept {
    const ApplicationCall engine(false);
    query.reset();
    table.reset();
  }
};
int GetSchema(ArrowArrayStream* stream, ArrowSchema* out) noexcept {
  if (!stream || !stream->release || !stream->private_data) { if (out) out->release = nullptr; return EINVAL; }
  auto& state = *static_cast<ExportedStream*>(stream->private_data);
  state.last.Clear();
  if (!out) { state.last.Message(EINVAL, "schema output is null"); return EINVAL; }
  *out = {};
  try { WriteSchema(state.schema, out); return 0; }
  catch (...) { return state.last.Capture(); }
}
int GetNext(ArrowArrayStream* stream, ArrowArray* out) noexcept {
  if (!stream || !stream->release || !stream->private_data) { if (out) out->release = nullptr; return EINVAL; }
  auto& state = *static_cast<ExportedStream*>(stream->private_data);
  state.last.Clear();
  if (!out) { state.last.Message(EINVAL, "array output is null"); return EINVAL; }
  *out = {};
  if (state.terminal.code) {
    state.last.Message(state.terminal.code, state.terminal.text());
    return state.last.code;
  }
  try {
    auto next = state.Next();
    if (next) WriteArray(*next, out);
    else { state.finished = true; state.Drop(); }
    return 0;
  } catch (...) {
    const auto code = state.last.Capture();
    state.terminal.Message(code, state.last.text());
    state.Drop();
    return code;
  }
}
const char* GetLastError(ArrowArrayStream* stream) noexcept {
  if (!stream || !stream->release || !stream->private_data) return "released Quixote stream";
  return static_cast<ExportedStream*>(stream->private_data)->last.text();
}
void ReleaseStream(ArrowArrayStream* stream) noexcept {
  if (!stream || !stream->release) return;
  stream->release = nullptr;
  try { delete static_cast<ExportedStream*>(stream->private_data); } catch (...) {}
  stream->private_data = nullptr;
}
void Publish(std::unique_ptr<ExportedStream> state, ArrowArrayStream* out) noexcept {
  *out = {GetSchema, GetNext, GetLastError, ReleaseStream, state.release()};
}
}  // namespace

namespace {
std::shared_ptr<BatchSource> Import(ArrowArrayStream* stream, UnreadColumns* unread) {
  if (!stream || !stream->release || !stream->get_schema || !stream->get_next) {
    throw EngineError(ErrorCode::Invalid, "incomplete or released Arrow stream");
  }
  Owned<ArrowSchema> c_schema;
  CheckStreamCall(stream, stream->get_schema(stream, &c_schema.value));
  auto schema = ReadSchema(&c_schema.value, unread);
  std::optional<std::vector<std::size_t>> places;
  if (unread && !unread->empty()) places = PlacesOfOthers(unread, schema.fields.size());
  auto result = std::make_shared<ImportedStream>(std::move(schema), c_schema, std::move(places));
  result->stream.value = *stream; stream->release = nullptr;
  return result;
}
}  // namespace

std::shared_ptr<BatchSource> ImportReadable(ArrowArrayStream* stream, UnreadColumns& unread) { return Import(stream, &unread); }
Batch ImportReadable(const ArrowSchema* schema, Owned<ArrowArray>& array, UnreadColumns& unread) {
  const auto readable = ReadSchema(schema, &unread).fields.size();
  if (unread.empty()) return ReadArray(schema, &array.value);
  const auto places = PlacesOfOthers(&unread, readable);
  Owned<ArrowArray> part;
  TakeColumns(*schema, places, array, part);
  std::vector<ArrowSchema*> columns;
  for (const auto place : places) columns.push_back(schema->children[place]);
  auto part_schema = *schema;  // Not an owner.
  part_schema.n_children = static_cast<int64_t>(columns.size());
  part_schema.children = columns.data();
  return ReadArray(&part_schema, &part.value);
}
bool HasColumns(const BatchSource& source) {
  const auto* stream = dynamic_cast<const ImportedStream*>(&source);
  return stream && stream->has_columns();
}
std::shared_ptr<BatchSource> SelectColumns(const std::shared_ptr<BatchSource>& source, std::span<const std::size_t> columns) {
  auto* stream = dynamic_cast<ImportedStream*>(source.get());
  if (!stream) return nullptr;
  // If a query reads the stream as it is, there is nothing to take out of each batch.
  if (std::ranges::equal(columns, std::views::iota(std::size_t{0}, stream->schema().fields.size()))) return source;
  return std::make_shared<ImportedStream>(*stream, columns);
}
}  // namespace quixote::detail::interop

namespace quixote {
std::shared_ptr<BatchSource> ImportStream(ArrowArrayStream* stream) {
  return detail::interop::Import(stream, nullptr);
}
void ExportStream(ResultStream stream, ArrowArrayStream* out) {
  using namespace detail::interop;
  if (!out || out->release) throw EngineError(ErrorCode::Invalid, "C Stream output must be empty");
  Publish(std::make_unique<ExportedStream>(std::move(stream)), out);
}
void ExportTable(const Table& table, ArrowArrayStream* out) {
  using namespace detail::interop;
  if (!out || out->release) throw EngineError(ErrorCode::Invalid, "C Stream output must be empty");
  Publish(std::make_unique<ExportedStream>(table), out);
}
}  // namespace quixote
