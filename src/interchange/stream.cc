// SPDX-License-Identifier: MIT
#include "internal.h"
#include <atomic>
#include <cerrno>
#include <mutex>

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
class ImportedStream final : public BatchSource {
 public:
  explicit ImportedStream(Schema schema) : schema_(std::move(schema)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    // Declared first, so that it releases after mutex_ is unlocked.
    Detached detached;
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
      Owned<ArrowArray> next;
      CheckStreamCall(&stream.value, stream.value.get_next(&stream.value, &next.value));
      if (cancelled_) throw EngineError(ErrorCode::Cancelled, "input stream cancelled");
      if (!next.value.release) { Detach(detached); return {}; }
      return ReadArray(&c_schema.value, &next.value);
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
  const Schema schema_;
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
    else { state.finished = true; state.query.reset(); state.table.reset(); }
    return 0;
  } catch (...) {
    const auto code = state.last.Capture();
    state.terminal.Message(code, state.last.text());
    state.query.reset(); state.table.reset();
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
}  // namespace quixote::detail::interop

namespace quixote {
std::shared_ptr<BatchSource> ImportStream(ArrowArrayStream* stream) {
  using namespace detail::interop;
  if (!stream || !stream->release || !stream->get_schema || !stream->get_next) {
    throw EngineError(ErrorCode::Invalid, "incomplete or released Arrow stream");
  }
  Owned<ArrowSchema> schema;
  CheckStreamCall(stream, stream->get_schema(stream, &schema.value));
  auto result = std::make_shared<ImportedStream>(ReadSchema(&schema.value));
  schema.MoveTo(&result->c_schema.value);
  result->stream.value = *stream; stream->release = nullptr;
  return result;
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
