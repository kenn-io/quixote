// SPDX-License-Identifier: MIT
#include "bindings.h"
#include "interchange/dictionary_keys.h"
#include "interchange/internal.h"
#include "interchange/table_scan.h"
#include "sql/catalog.h"
#include "table_source.h"
#include <cerrno>
#include <cstring>
#include <exception>
#include <nanobind/stl/unique_ptr.h>

namespace quixote::python {
namespace {
using detail::interop::Owned;
// A release callback can take the GIL, so it can be where Python ends the thread.
template <class T> void Release(T* value) noexcept {
  if (!value->release) return;
  try { value->release(value); } catch (...) { if (!std::current_exception()) StopThread(); }
  value->release = nullptr;
}
// A destructor can run while its thread has a Python exception pending: the
// interpreter drops objects as it unwinds, for example after Ctrl-C. A foreign
// release callback must neither see that exception nor clear it. If Python is shutting
// down, a worker cannot get in and leaves the object where it is.
struct ReleaseScope {
  ReleaseScope() { if (lock) pending.emplace(); }
  explicit operator bool() const { return static_cast<bool>(lock); }
  WithGil lock;
  std::optional<nb::error_scope> pending;
};
struct PythonOwner {
  explicit PythonOwner(nb::handle owner) : object(owner.inc_ref().ptr()) {}
  ~PythonOwner() { if (ReleaseScope scope; scope) StopIfEnded([this] { Py_DECREF(object); }); }
  PyObject* object;
};
// Only the root is replaced; its foreign release callback still sees the exact
// struct it exported. The root also retains the Python producer.
template <class T> struct ForeignOwner {
  T original{};
  std::shared_ptr<PythonOwner> producer;
  ~ForeignOwner() {
    if (ReleaseScope scope; scope) { Release(&original); producer.reset(); }
  }
  static void Free(T* value) noexcept {
    if (!value->release) return;
    value->release = nullptr;
    delete static_cast<std::shared_ptr<ForeignOwner>*>(value->private_data);
    value->private_data = nullptr;
  }
};
template <class T>
void WrapForeign(T* value, const std::shared_ptr<PythonOwner>& producer) {
  if (!value->release) return;
  auto state = std::make_shared<ForeignOwner<T>>();
  auto holder = std::make_unique<std::shared_ptr<ForeignOwner<T>>>(state);
  state->producer = producer;
  state->original = *value;
  value->release = ForeignOwner<T>::Free;
  value->private_data = holder.release();
}
template <class T> T* CapsulePointer(nb::handle capsule, const char* name) {
  auto* value = static_cast<T*>(PyCapsule_GetPointer(capsule.ptr(), name));
  if (!value) throw nb::python_error();
  if (!value->release) throw nb::value_error("Arrow capsule has already been consumed");
  return value;
}
template <class T> constexpr const char* CapsuleName();
template <> constexpr const char* CapsuleName<ArrowSchema>() { return "arrow_schema"; }
template <> constexpr const char* CapsuleName<ArrowArray>() { return "arrow_array"; }
template <> constexpr const char* CapsuleName<ArrowArrayStream>() { return "arrow_array_stream"; }
template <class T> nb::object NewCapsule() {
  auto value = std::make_unique<T>();
  auto* capsule = PyCapsule_New(value.get(), CapsuleName<T>(), [](PyObject* capsule) noexcept {
    auto* value = static_cast<T*>(PyCapsule_GetPointer(capsule, CapsuleName<T>()));
    if (!value) { PyErr_Clear(); return; }
    WithoutGil unlock;
    Release(value);
    delete value;
  });
  if (!capsule) throw nb::python_error();
  value.release();
  return nb::steal(capsule);
}
// Fresh output capsules intentionally have no release callback yet.
template <class T> T* OutputPointer(nb::handle capsule) {
  return static_cast<T*>(PyCapsule_GetPointer(capsule.ptr(), CapsuleName<T>()));
}
void CheckRequested(nb::handle schema) {
  if (!schema.is_none()) throw EngineError(ErrorCode::NotImplemented, "requested_schema is not supported");
}

struct CallbackError {
  // Stream callbacks are serialized by the imported native source.
  std::exception_ptr first;
  void Capture() noexcept { if (!first) first = std::current_exception(); }
  // A Python exception continues as PythonProducerError; other errors keep their type.
  void Rethrow() {
    if (!first) return;
    auto error = std::exchange(first, {});
    bool python = false;
    try { std::rethrow_exception(error); }
    catch (const nb::python_error&) { python = true; }
    catch (...) {}
    if (python) throw PythonProducerError(std::move(error));
    std::rethrow_exception(error);
  }
};
}  // namespace

void PythonProducerError::Restore() const {
  // Dropping the holder's reference here releases the traceback for every copy.
  auto error = std::exchange(*holder_, {});
  try {
    if (error) std::rethrow_exception(error);
  } catch (nb::python_error& python) {
    python.restore();
    return;
  } catch (...) {
  }
  PyErr_SetString(PyExc_RuntimeError, what());
}

namespace {
struct PythonStream {
  ArrowArrayStream original{};
  Owned<ArrowSchema> prefetched_schema;
  bool owns = false;
  std::shared_ptr<PythonOwner> producer;
  std::shared_ptr<CallbackError> error;
  ~PythonStream() {
    if (ReleaseScope scope; scope) {
      Release(&prefetched_schema.value);
      if (owns) Release(&original);
      producer.reset();
    } else {
      prefetched_schema.value.release = nullptr;
    }
  }
  template <class T> int Call(T* out) noexcept {
    *out = {};
    WithGil lock;
    if (!lock) return ECANCELED;
    try {
      const int code = [&] {
        if constexpr (std::is_same_v<T, ArrowSchema>) return original.get_schema(&original, out);
        else return original.get_next(&original, out);
      }();
      if (PyErr_Occurred()) throw nb::python_error();
      if (code) { Release(out); return code; }
      WrapForeign(out, producer);
      return 0;
    } catch (...) {
      if (!std::current_exception()) StopThread();
      error->Capture();
      Release(out);
      return EIO;
    }
  }
  static PythonStream& Get(ArrowArrayStream* stream) { return *static_cast<PythonStream*>(stream->private_data); }
  static int Schema(ArrowArrayStream* stream, ArrowSchema* out) noexcept {
    auto& state = Get(stream);
    if (state.prefetched_schema.value.release) {
      *out = {};
      WithGil lock;
      if (!lock) return ECANCELED;
      try {
        state.prefetched_schema.MoveTo(out);
        WrapForeign(out, state.producer);
        return 0;
      } catch (...) {
        if (!std::current_exception()) StopThread();
        state.error->Capture();
        Release(out);
        return EIO;
      }
    }
    return state.Call(out);
  }
  static int Next(ArrowArrayStream* stream, ArrowArray* out) noexcept { return Get(stream).Call(out); }
  static const char* Error(ArrowArrayStream* stream) noexcept {
    auto& state = Get(stream);
    if (state.error->first) return "Python Arrow producer failed";
    WithGil lock;
    if (!lock) return "Python is shutting down";
    try { return state.original.get_last_error ? state.original.get_last_error(&state.original) : nullptr; }
    catch (...) {
      if (!std::current_exception()) StopThread();
      state.error->Capture();
      return "Python Arrow producer failed";
    }
  }
  static void Free(ArrowArrayStream* stream) noexcept {
    stream->release = nullptr;
    delete static_cast<PythonStream*>(stream->private_data);
    stream->private_data = nullptr;
  }
};
class PythonSource final : public BatchSource, public detail::QueryReads {
 public:
  explicit PythonSource(std::shared_ptr<CallbackError> error) : error_(std::move(error)) {}
  const Schema& schema() const override { return inner->schema(); }
  std::optional<Batch> Next() override {
    try { return inner->Next(); }
    catch (...) { error_->Rethrow(); throw; }
  }
  void RequestCancel() noexcept override { inner->RequestCancel(); }
  const std::shared_ptr<CallbackError>& error() const { return error_; }
  std::optional<Batch> NextForQuery(detail::SourceRead& read) override {
    try {
      if (auto* special = dynamic_cast<detail::QueryReads*>(inner.get())) return special->NextForQuery(read);
      return inner->Next();
    } catch (...) { error_->Rethrow(); throw; }
  }
  std::shared_ptr<BatchSource> inner;
 private:
  std::shared_ptr<CallbackError> error_;
};

// For a query that reads no column, but counts the rows.
class RowsOnly final : public BatchSource {
 public:
  RowsOnly(std::shared_ptr<BatchSource> source, Schema schema) : source_(std::move(source)), schema_(std::move(schema)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    const auto batch = source_->Next();
    if (!batch) return {};
    return Batch::WithoutColumns(schema_, batch->num_rows());
  }
  void RequestCancel() noexcept override { source_->RequestCancel(); }
 private:
  const std::shared_ptr<BatchSource> source_;
  const Schema schema_;
};

// An exported live cursor retains its Session. A foreign consumer can call us
// with the GIL held: release it before native execution or cancellation drains.
struct CursorOwner {
  // The native cursor goes before the last public Session owner.
  ~CursorOwner() { Release(&inner.value); }
  Owned<ArrowArrayStream> inner;
  std::shared_ptr<Session> session;
  static CursorOwner& Get(ArrowArrayStream* stream) { return *static_cast<CursorOwner*>(stream->private_data); }
  static int Schema(ArrowArrayStream* stream, ArrowSchema* out) noexcept {
    WithoutGil unlock; auto& inner = Get(stream).inner.value;
    return inner.get_schema(&inner, out);
  }
  static int Next(ArrowArrayStream* stream, ArrowArray* out) noexcept {
    if (!CanFinish()) { *out = {}; return ECANCELED; }
    WithoutGil unlock; auto& inner = Get(stream).inner.value;
    return inner.get_next(&inner, out);
  }
  static const char* Error(ArrowArrayStream* stream) noexcept {
    if (!CanFinish()) return "the program is ending and a Python source does not return";
    auto& inner = Get(stream).inner.value; return inner.get_last_error(&inner);
  }
  static void Free(ArrowArrayStream* stream) noexcept {
    stream->release = nullptr;
    std::unique_ptr<CursorOwner> state(static_cast<CursorOwner*>(std::exchange(stream->private_data, nullptr)));
    Drop(state);
  }
};
}  // namespace

bool IsPolarsLazyFrame(nb::handle input) {
  if (!input.is_valid() || PyType_Check(input.ptr())) return false;
  nb::handle type(reinterpret_cast<PyObject*>(Py_TYPE(input.ptr())));
  nb::object name = nb::getattr(type, "__name__", nb::none());
  if (!name.is_valid() || !PyUnicode_Check(name.ptr()) ||
      PyUnicode_CompareWithASCIIString(name.ptr(), "LazyFrame") != 0) {
    return false;
  }
  nb::object mod = nb::getattr(type, "__module__", nb::none());
  if (!mod.is_valid() || !PyUnicode_Check(mod.ptr())) return false;
  Py_ssize_t len = 0;
  const char* ptr = PyUnicode_AsUTF8AndSize(mod.ptr(), &len);
  if (!ptr) {
    PyErr_Clear();
    return false;
  }
  const std::string_view module_name(ptr, static_cast<size_t>(len));
  return module_name == "polars" || module_name.starts_with("polars.");
}

namespace {
enum class Reader { Sql, Other };
// An error leaves the data as they are, so this comes before anything takes them over.
void RequireReader(Reader reader, const detail::UnreadColumns& unread) {
  if (!unread.empty() && reader != Reader::Sql)
    throw EngineError(ErrorCode::NotImplemented, unread.front().why + ". Leave it out of the data, or register them and name the columns in SQL");
}

// Takes over an already-opened Arrow stream, optionally with a prefetched schema. Needs the GIL.
std::shared_ptr<PythonSource> OpenStreamFrom(nb::handle input, ArrowArrayStream* stream, Owned<ArrowSchema>& prefetched,
                                             Reader reader, detail::UnreadColumns& unread) {
  if (!stream->get_schema || !stream->get_next) throw nb::value_error("incomplete Arrow stream");
  auto error = std::make_shared<CallbackError>();
  auto source = std::make_shared<PythonSource>(error);
  auto state = std::make_unique<PythonStream>();
  state->original = *stream;
  if (prefetched.value.release) prefetched.MoveTo(&state->prefetched_schema.value);
  state->producer = std::make_shared<PythonOwner>(input);
  state->error = error;
  auto* pending = state.get();
  Owned<ArrowArrayStream> wrapped;
  wrapped.value = {PythonStream::Schema, PythonStream::Next, PythonStream::Error, PythonStream::Free, state.release()};
  try { source->inner = detail::interop::ImportReadable(&wrapped.value, unread); }
  catch (...) { error->Rethrow(); throw; }
  RequireReader(reader, unread);
  pending->owns = true;
  stream->release = nullptr;
  return source;
}

// Takes over the stream that a producer gives, without the columns that cannot be read. Needs the GIL.
std::shared_ptr<PythonSource> OpenStream(nb::handle input, Reader reader, detail::UnreadColumns& unread) {
  nb::object capsule = input.attr("__arrow_c_stream__")();
  auto* stream = CapsulePointer<ArrowArrayStream>(capsule, "arrow_array_stream");
  Owned<ArrowSchema> none;
  return OpenStreamFrom(input, stream, none, reader, unread);
}

// The same for a thread of the engine.
std::shared_ptr<PythonSource> OpenAgain(const PythonOwner& table) {
  CallbackError error;
  std::shared_ptr<PythonSource> source;
  {
    WithGil lock;
    if (!lock) throw EngineError(ErrorCode::Cancelled, "Python is shutting down");
    try {
      detail::UnreadColumns unread;  // The same as the first time.
      source = OpenStream(table.object, Reader::Sql, unread);
    }
    catch (...) {
      if (!std::current_exception()) StopThread();
      error.Capture();
    }
  }
  error.Rethrow();
  return source;
}

// Whether `input` is of a class of a module. If the program has not loaded the module, it is not, and nothing is imported:
// that would take time, and is an error while Python shuts down.
bool IsInstanceOf(nb::handle input, const char* module, const char* name) {
  const auto loaded = nb::steal(PyImport_GetModule(nb::str(module).ptr()));
  if (!loaded.is_valid()) {
    PyErr_Clear();
    return false;
  }
  const nb::object type = nb::getattr(loaded, name, nb::none());
  return PyType_Check(type.ptr()) && nb::isinstance(input, type);
}

// What gives the same rows each time that somebody asks it for a stream, if `input` is a table in memory. A Polars frame can
// change in place, so that is a copy of it, which shares the columns. pandas would make a PyArrow table for each stream, and
// so does this, once. With `copy_mutable`, a pandas frame is deep-copied first so later in-place mutations cannot alter a
// registered table.
nb::object InMemory(nb::handle input, bool copy_mutable = false) {
  if (IsInstanceOf(input, "pyarrow", "Table") || IsInstanceOf(input, "pyarrow", "ChunkedArray")) return nb::borrow(input);
  if (IsInstanceOf(input, "polars", "DataFrame") || IsInstanceOf(input, "polars", "Series")) return input.attr("clone")();
  if (IsInstanceOf(input, "pandas", "DataFrame")) {
    nb::object frame = copy_mutable ? input.attr("copy")(nb::arg("deep") = true) : nb::borrow(input);
    return nb::module_::import_("pyarrow").attr("Table").attr("from_pandas")(frame);
  }
  return {};
}

bool HasTextDictionary(const ArrowSchema& schema, std::span<const std::size_t> places) {
  if (!schema.release || !schema.format || std::strcmp(schema.format, "+s") != 0) return false;
  for (const auto place : places) {
    if (place < static_cast<std::size_t>(schema.n_children) && schema.children[place] &&
        detail::interop::HasTextEntries(*schema.children[place]))
      return true;
  }
  return false;
}

// Takes all batches that `table` gives now. Needs the GIL.
void TakeBatches(nb::handle table, detail::interop::ForeignBatches& out) {
  using detail::interop::ForeignBatches;
  nb::object capsule = table.attr("__arrow_c_stream__")();
  auto* stream = CapsulePointer<ArrowArrayStream>(capsule, "arrow_array_stream");
  if (!stream->get_schema || !stream->get_next) throw nb::value_error("incomplete Arrow stream");
  const auto check = [&](int code) {
    if (PyErr_Occurred()) throw nb::python_error();
    if (!code) return;
    const char* message = stream->get_last_error ? stream->get_last_error(stream) : nullptr;
    throw EngineError(code == ENOMEM ? ErrorCode::ResourceLimit : ErrorCode::IO, message ? message : "Arrow stream callback failed");
  };
  if (!out.schema.value.release) check(stream->get_schema(stream, &out.schema.value));
  // There can be very many batches, so all of them are released together and not each with the GIL of its own.
  out.free = [owner = std::make_shared<PythonOwner>(table)](ForeignBatches& batches) mutable {
    if (ReleaseScope scope; scope) {
      batches.Free();
      owner.reset();
    } else {
      batches.schema.value.release = nullptr;  // Python is shutting down, and everything stays where it is.
    }
  };
  for (;;) {
    Owned<ArrowArray> next;
    check(stream->get_next(stream, &next.value));
    if (!next.value.release) return;
    next.MoveTo(&out.arrays.emplace_back());
  }
}

// A PyArrow table or a Polars frame. `places` says where the columns of `schema` are among all of its columns.
std::shared_ptr<const detail::interop::TableInMemory> TableOf(nb::handle table, Schema schema, std::vector<std::size_t> places) {
  using detail::interop::ForeignBatches;
  auto out = std::make_shared<detail::interop::TableInMemory>();
  out->schema = std::move(schema);
  out->rows = nb::len(table);
  auto owner = std::make_shared<PythonOwner>(table);
  // To hand over a batch, PyArrow makes several objects for each column. So it is asked only for those that are needed.
  const bool arrow = IsInstanceOf(table, "pyarrow", "Table");
  const auto select = [owner, places = std::move(places), arrow](
                          std::span<const std::size_t> columns, ForeignBatches& batches) {
    auto from = nb::borrow(owner->object);
    if (!arrow) {
      for (const auto column : columns) batches.places.push_back(places[column]);
      return from;
    }
    nb::list wanted;
    for (const auto column : columns) {
      wanted.append(places[column]);
      batches.places.push_back(batches.places.size());
    }
    return nb::object(from.attr("select")(wanted));
  };
  out->open = [select](std::span<const std::size_t> columns) {
    auto batches = std::make_shared<ForeignBatches>();
    CallbackError error;
    {
      WithGil lock;
      if (!lock) throw EngineError(ErrorCode::Cancelled, "Python is shutting down");
      try { TakeBatches(select(columns, *batches), *batches); }
      catch (...) {
        if (!std::current_exception()) StopThread();
        error.Capture();
      }
    }
    error.Rethrow();
    return batches;
  };
  out->look = [select, arrow, all = out->rows](std::span<const std::size_t> columns, std::span<const uint64_t> begins, uint64_t rows) -> std::shared_ptr<const ForeignBatches> {
    auto batches = std::make_shared<ForeignBatches>();
    WithGil lock;
    if (!lock) return nullptr;
    try {
      auto from = select(columns, *batches);
      // It takes less time to get the addresses of a hundred batches than to make as many slices. Nobody reads the rows here.
      const auto parts = columns.empty() ? 0 : arrow ? nb::cast<uint64_t>(from.attr("column")(0).attr("num_chunks")) : nb::cast<uint64_t>(from.attr("n_chunks")());
      if (parts > 128) {
        nb::list slices;
        for (const auto begin : begins) if (begin < all) slices.append(from.attr("slice")(begin, std::min(rows, all - begin)));
        from = arrow ? nb::module_::import_("pyarrow").attr("concat_tables")(slices)
                     : nb::module_::import_("polars").attr("concat")(slices, nb::arg("rechunk") = false);
        batches->pieces = true;
      }
      TakeBatches(from, *batches);
      return batches;
    } catch (...) {
      if (!std::current_exception()) StopThread();
      return nullptr;
    }
  };
  return out;
}

std::unique_ptr<PyQuery> Import(PySession& session, nb::handle input, Reader reader, bool keep_batches = false) {
  if (nb::isinstance<Table>(input)) {
    return std::make_unique<PyQuery>(session.value->FromTable(nb::cast<Table>(input)), session.value);
  }
  if (nb::isinstance<Batch>(input)) {
    auto batch = nb::cast<Batch>(input);
    return std::make_unique<PyQuery>(session.value->FromTable(Table::FromBatches(batch.schema(), {batch})), session.value);
  }
  if (nb::isinstance<PyStream>(input)) {
    // Threads of a runtime cannot wait for its queries. And to read the stream to its end here could take forever: with
    // other streams open, its query may not have begun, and wait for their memory. An error now leaves it as it is.
    auto& stream = nb::cast<PyStream&>(input);
    Busy busy(stream);
    if (detail::RuntimeAccess::Bind(*stream.session).runtime == detail::RuntimeAccess::Bind(*session.value).runtime)
      throw nb::value_error("a Stream cannot be read by a query of the same runtime; use the result of collect() instead, "
                            "or the query itself in the same session");
  }
  if (IsPolarsLazyFrame(input)) {
    throw nb::type_error(
        "polars.LazyFrame does not implement the Arrow PyCapsule interface; call .collect() to materialize a DataFrame first");
  }
  if (PyType_Check(input.ptr())) {
    throw nb::type_error("input must implement __arrow_c_array__ or __arrow_c_stream__");
  }
  detail::UnreadColumns unread;
  const auto make = [&](Query query) {
    if (!unread.empty()) query = detail::QueryAccess::WithUnread(query, std::make_shared<const detail::UnreadColumns>(std::move(unread)));
    return std::make_unique<PyQuery>(std::move(query), session.value);
  };
  if (nb::hasattr(input, "__arrow_c_array__")) {
    nb::object pair = input.attr("__arrow_c_array__")();
    if (!PyTuple_Check(pair.ptr()) || PyTuple_GET_SIZE(pair.ptr()) != 2) {
      throw nb::type_error("__arrow_c_array__ must return (schema, array) capsules");
    }
    auto* schema = CapsulePointer<ArrowSchema>(nb::handle(PyTuple_GET_ITEM(pair.ptr(), 0)), "arrow_schema");
    auto* array = CapsulePointer<ArrowArray>(nb::handle(PyTuple_GET_ITEM(pair.ptr(), 1)), "arrow_array");
    auto state = std::make_shared<ForeignOwner<ArrowArray>>();
    auto holder = std::make_unique<std::shared_ptr<ForeignOwner<ArrowArray>>>(state);
    state->producer = std::make_shared<PythonOwner>(input);
    auto* pending = state.get();
    Owned<ArrowArray> wrapped;
    wrapped.value = *array;
    wrapped.value.release = ForeignOwner<ArrowArray>::Free;
    wrapped.value.private_data = holder.release();
    // Rejection leaves both capsules live. Adoption below cannot allocate.
    auto batch = detail::interop::ImportReadable(schema, wrapped, unread);
    RequireReader(reader, unread);
    auto query = make(session.value->FromTable(Table::FromBatches(batch.schema(), {batch})));
    pending->original = *array;
    array->release = nullptr;
    detail::interop::Release(schema);
    return query;
  }
  if (nb::hasattr(input, "__arrow_c_stream__")) {
    // A table can be read again and again. Of another producer nobody knows whether it would begin anew, and a reader that
    // is at its end would give no rows, without an error.
    const auto again = InMemory(input);
    const auto first = OpenStream(again.is_valid() ? nb::handle(again) : input, reader, unread);
    // A Series can be a stream of one column that is not in a record batch.
    const bool selects = detail::interop::HasColumns(*first->inner);
    if (!selects && !again.is_valid()) return make(session.value->FromSource(first));
    // The scan divides large batches. A registered table keeps those of the application: some functions need no copy of a
    // column that is in one piece.
    if (selects && again.is_valid() && !keep_batches) {
      auto table = TableOf(again, first->schema(), detail::PlacesOfOthers(&unread, first->schema().fields.size()));
      return make(detail::interop::ScanTable(*session.value, std::move(table)));
    }
    // Once the plan is known, the stream gives only the columns that the query reads. It can do that for one execution.
    auto open = [first, selects, table = again.is_valid() ? std::make_shared<PythonOwner>(again) : nullptr,
                 opened = std::make_shared<std::atomic<bool>>(false)](const ScanRequest& request) -> std::shared_ptr<BatchSource> {
      auto stream = first;
      if (opened->exchange(true)) {
        if (!table) throw EngineError(ErrorCode::Invalid, "stream input has already been executed");
        stream = OpenAgain(*table);
      }
      if (!selects && request.columns.empty()) return std::make_shared<RowsOnly>(std::move(stream), request.Project(first->schema()));
      if (!selects) return stream;
      auto part = std::make_shared<PythonSource>(stream->error());
      part->inner = detail::interop::SelectColumns(stream->inner, request.columns);
      return part;
    };
    auto schema = first->schema();
    // A table in memory knows its number of rows, which helps to order joins. A stream does not.
    SourceOptions options;
    if (again.is_valid()) options.estimated_rows = nb::len(again);
    return make(session.value->FromSource(std::move(schema), std::move(open), options));
  }
  throw nb::type_error("input must implement __arrow_c_array__ or __arrow_c_stream__");
}

}  // namespace

std::unique_ptr<PyQuery> FromArrow(PySession& session, nb::handle input) { return Import(session, input, Reader::Other); }
std::unique_ptr<PyQuery> FromArrowForSql(PySession& session, nb::handle input) { return Import(session, input, Reader::Sql); }

PreparedArrowRegistration PrepareArrowToRegister(PySession& session, std::string_view name, nb::handle input,
                                                 const std::vector<std::string>& primary_key) {
  const auto check_key = [&](const Schema& schema) {
    if (!primary_key.empty()) (void)detail::ResolvePrimaryKey(name, schema, primary_key);
  };
  if (nb::isinstance<Table>(input) || nb::isinstance<Batch>(input) || nb::isinstance<PyStream>(input) ||
      IsPolarsLazyFrame(input) || PyType_Check(input.ptr())) {
    auto query = Import(session, input, Reader::Sql, true);
    check_key(query->value->schema());
    return {{}, {}, std::move(query)};
  }
  detail::UnreadColumns unread;
  const auto make = [&](Query query) {
    if (!unread.empty())
      query = detail::QueryAccess::WithUnread(query, std::make_shared<const detail::UnreadColumns>(std::move(unread)));
    return std::make_unique<PyQuery>(std::move(query), session.value);
  };
  if (nb::hasattr(input, "__arrow_c_array__")) {
    nb::object pair = input.attr("__arrow_c_array__")();
    if (!PyTuple_Check(pair.ptr()) || PyTuple_GET_SIZE(pair.ptr()) != 2) {
      throw nb::type_error("__arrow_c_array__ must return (schema, array) capsules");
    }
    auto* schema = CapsulePointer<ArrowSchema>(nb::handle(PyTuple_GET_ITEM(pair.ptr(), 0)), "arrow_schema");
    auto* array = CapsulePointer<ArrowArray>(nb::handle(PyTuple_GET_ITEM(pair.ptr(), 1)), "arrow_array");
    if (schema->format && std::strcmp(schema->format, "+s") == 0) {
      auto native_schema = detail::interop::ReadSchema(schema, &unread);
      check_key(native_schema);
      auto places = detail::PlacesOfOthers(&unread, native_schema.fields.size());
      if (HasTextDictionary(*schema, places)) {
        auto batches = std::make_shared<detail::interop::ForeignBatches>();
        batches->places = std::move(places);
        batches->arrays.reserve(1);
        batches->free = [owner = std::make_shared<PythonOwner>(input)](detail::interop::ForeignBatches& b) mutable {
          if (ReleaseScope scope; scope) {
            b.Free();
            owner.reset();
          } else {
            b.schema.value.release = nullptr;
            b.arrays.clear();
          }
        };
        batches->schema.value = *schema;
        schema->release = nullptr;
        batches->arrays.push_back(*array);
        array->release = nullptr;
        std::shared_ptr<const detail::RegisteredScan> scan;
        {
          WithoutGil unlock;
          scan = detail::interop::CaptureRegisteredScan(std::move(batches), std::move(native_schema));
        }
        auto unread_ptr = unread.empty() ? nullptr : std::make_shared<const detail::UnreadColumns>(std::move(unread));
        return {std::move(scan), std::move(unread_ptr), nullptr};
      }
      unread.clear();
    }
    auto state = std::make_shared<ForeignOwner<ArrowArray>>();
    auto holder = std::make_unique<std::shared_ptr<ForeignOwner<ArrowArray>>>(state);
    state->producer = std::make_shared<PythonOwner>(input);
    auto* pending = state.get();
    Owned<ArrowArray> wrapped;
    wrapped.value = *array;
    wrapped.value.release = ForeignOwner<ArrowArray>::Free;
    wrapped.value.private_data = holder.release();
    auto batch = detail::interop::ImportReadable(schema, wrapped, unread);
    check_key(batch.schema());
    auto query = make(session.value->FromTable(Table::FromBatches(batch.schema(), {batch})));
    pending->original = *array;
    array->release = nullptr;
    detail::interop::Release(schema);
    return {{}, {}, std::move(query)};
  }
  if (nb::hasattr(input, "__arrow_c_stream__")) {
    const auto again = InMemory(input, true);
    const nb::handle target = again.is_valid() ? nb::handle(again) : input;
    nb::object capsule = target.attr("__arrow_c_stream__")();
    auto* stream = CapsulePointer<ArrowArrayStream>(capsule, "arrow_array_stream");
    if (!stream->get_schema || !stream->get_next) throw nb::value_error("incomplete Arrow stream");
    const auto check = [&](int code) {
      if (PyErr_Occurred()) throw nb::python_error();
      if (!code) return;
      const char* message = stream->get_last_error ? stream->get_last_error(stream) : nullptr;
      throw EngineError(code == ENOMEM ? ErrorCode::ResourceLimit : ErrorCode::IO,
                        message ? message : "Arrow stream callback failed");
    };
    Owned<ArrowSchema> raw_schema;
    check(stream->get_schema(stream, &raw_schema.value));
    if (raw_schema.value.format && std::strcmp(raw_schema.value.format, "+s") == 0) {
      auto native_schema = detail::interop::ReadSchema(&raw_schema.value, &unread);
      check_key(native_schema);
      auto places = detail::PlacesOfOthers(&unread, native_schema.fields.size());
      if (HasTextDictionary(raw_schema.value, places)) {
        auto batches = std::make_shared<detail::interop::ForeignBatches>();
        batches->places = std::move(places);
        batches->free = [owner = std::make_shared<PythonOwner>(target)](detail::interop::ForeignBatches& b) mutable {
          if (ReleaseScope scope; scope) {
            b.Free();
            owner.reset();
          } else {
            b.schema.value.release = nullptr;
            b.arrays.clear();
          }
        };
        raw_schema.MoveTo(&batches->schema.value);
        for (;;) {
          Owned<ArrowArray> next;
          check(stream->get_next(stream, &next.value));
          if (!next.value.release) break;
          next.MoveTo(&batches->arrays.emplace_back());
        }
        capsule = nb::none();
        std::shared_ptr<const detail::RegisteredScan> scan;
        {
          WithoutGil unlock;
          scan = detail::interop::CaptureRegisteredScan(std::move(batches), std::move(native_schema));
        }
        auto unread_ptr = unread.empty() ? nullptr : std::make_shared<const detail::UnreadColumns>(std::move(unread));
        return {std::move(scan), std::move(unread_ptr), nullptr};
      }
      unread.clear();
    }
    const auto first = OpenStreamFrom(target, stream, raw_schema, Reader::Sql, unread);
    check_key(first->schema());
    const bool selects = detail::interop::HasColumns(*first->inner);
    if (!selects && !again.is_valid()) return {{}, {}, make(session.value->FromSource(first))};
    auto open = [first, selects, table = again.is_valid() ? std::make_shared<PythonOwner>(again) : nullptr,
                 opened = std::make_shared<std::atomic<bool>>(false)](const ScanRequest& request) -> std::shared_ptr<BatchSource> {
      auto source = first;
      if (opened->exchange(true)) {
        if (!table) throw EngineError(ErrorCode::Invalid, "stream input has already been executed");
        source = OpenAgain(*table);
      }
      if (!selects && request.columns.empty()) return std::make_shared<RowsOnly>(std::move(source), request.Project(first->schema()));
      if (!selects) return source;
      auto part = std::make_shared<PythonSource>(source->error());
      part->inner = detail::interop::SelectColumns(source->inner, request.columns);
      return part;
    };
    auto schema = first->schema();
    SourceOptions options;
    if (again.is_valid()) options.estimated_rows = nb::len(again);
    return {{}, {}, make(session.value->FromSource(std::move(schema), std::move(open), options))};
  }
  throw nb::type_error("input must implement __arrow_c_array__ or __arrow_c_stream__");
}

std::unique_ptr<PyQuery> FromPolars(PySession& session, nb::handle input) {
  return FromArrow(session, input);
}
nb::object ExportBatch(const Batch& batch, nb::handle requested_schema) {
  CheckRequested(requested_schema);
  auto schema = NewCapsule<ArrowSchema>();
  auto array = NewCapsule<ArrowArray>();
  ExportArray(batch, OutputPointer<ArrowSchema>(schema), OutputPointer<ArrowArray>(array));
  return nb::make_tuple(schema, array);
}
nb::object ExportResult(const Table& result, nb::handle requested_schema) {
  CheckRequested(requested_schema);
  auto capsule = NewCapsule<ArrowArrayStream>();
  ExportTable(result, OutputPointer<ArrowArrayStream>(capsule));
  return capsule;
}
nb::object ExportCursor(PyStream& stream, nb::handle requested_schema) {
  CheckRequested(requested_schema);
  Busy busy(stream);
  auto capsule = NewCapsule<ArrowArrayStream>();
  auto state = std::make_unique<CursorOwner>();
  state->session = stream.session;
  {
    WithoutGil unlock;
    ExportStream(std::move(*stream.value), &state->inner.value);
    stream.value.reset(); stream.session.reset();
  }
  *OutputPointer<ArrowArrayStream>(capsule) = {CursorOwner::Schema, CursorOwner::Next, CursorOwner::Error, CursorOwner::Free, state.release()};
  return capsule;
}
}  // namespace quixote::python
