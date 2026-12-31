// SPDX-License-Identifier: MIT
#include "internal.h"
#include "interchange/foreign.h"
#include "memory.h"
#include "table_source.h"
#include "utf8.h"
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
template <class Offset>
bool MonotonicOffsets(const std::byte* offsets, int64_t length) {
  using Bits = std::make_unsigned_t<Offset>;
  if (LoadOffset<Offset>(offsets, 0) < 0) return false;
  Bits wrong = 0;
  for (int64_t i = 0; i < length; ++i) {
    const auto next = static_cast<Bits>(LoadOffset<Offset>(offsets, i + 1));
    wrong |= next | (next - static_cast<Bits>(LoadOffset<Offset>(offsets, i)));
  }
  return static_cast<Offset>(wrong) >= 0;
}

// A grouping reads only the entries named by non-null rows. A producer can supply several numbers for the same
// text, or different dictionaries from one batch to the next. The grouping interns the strings by value.
Column ReadKey(const ArrowSchema& field, const ArrowArray& column, const Field& target, int64_t skip, int64_t rows,
               const std::shared_ptr<void>& owner, const std::shared_ptr<QueryBudget>& budget, SourceKey& key) {
  const foreign::Source indices(&field, &column);
  if (skip > column.length || rows > column.length - skip) foreign::Malformed("dictionary column too short");
  const auto& entries = *column.dictionary;
  const foreign::Source texts(field.dictionary, &entries);
  const auto& ledger = budget->state()->ledger;
  const auto borrow = [&](const void* data, size_t bytes) {
    return bytes ? Buffer::Import(ledger, owner, {static_cast<const std::byte*>(data), bytes}) : Buffer{};
  };
  Column out;
  const auto width = target.type.offset_width();
  const auto* offsets = static_cast<const std::byte*>(entries.buffers[1]) + CheckedSize(entries.offset, width);
  const auto end_offset = StringOffset(offsets, entries.length, width);
  const auto* bytes = end_offset ? static_cast<const std::byte*>(entries.buffers[2]) : nullptr;
  if (!key.dictionary) {
    Column values;
    values.offset_width = width;
    values.offsets = borrow(offsets, CheckedSize(entries.length + 1, width));
    if (bytes) values.values = borrow(bytes, end_offset);
    key.dictionary = NestedColumns::MakeDictionary(budget, target.type, entries.length, std::move(values));
    key.offsets_checked = width == 8 ? MonotonicOffsets<int64_t>(offsets, entries.length)
                                     : MonotonicOffsets<int32_t>(offsets, entries.length);
  }
  out.children = key.dictionary;
  const bool signed32 = indices.Type() == NANOARROW_TYPE_INT32;
  const bool unsigned32 = indices.Type() == NANOARROW_TYPE_UINT32;
  const bool direct = (signed32 || unsigned32) && !texts.has_validity();
  const bool nullable = indices.has_validity() || texts.has_validity();
  MutableBuffer numbers, validity;
  if (direct) {
    out.offset = column.offset + skip;
    out.values = borrow(column.buffers[1], CheckedSize(out.offset + rows, sizeof(uint32_t)));
    if (nullable) out.validity = borrow(column.buffers[0], (out.offset + rows + 7) / 8);
    if (key.offsets_checked && !nullable) {
      const auto* data = out.values.data() + CheckedSize(out.offset, sizeof(uint32_t));
      const auto limit = static_cast<uint64_t>(entries.length);
      uint32_t bad = 0;
      if (signed32 && limit <= INT32_MAX) {
        const auto cap = static_cast<uint32_t>(limit);
        for (int64_t i = 0; i < rows; ++i) {
          uint32_t v;
          std::memcpy(&v, data + i * sizeof(uint32_t), sizeof(uint32_t));
          bad |= v >= cap;
        }
      } else if (signed32) {
        for (int64_t i = 0; i < rows; ++i) {
          int32_t v;
          std::memcpy(&v, data + i * sizeof(int32_t), sizeof(int32_t));
          bad |= v < 0;
        }
      } else {
        for (int64_t i = 0; i < rows; ++i) {
          uint32_t v;
          std::memcpy(&v, data + i * sizeof(uint32_t), sizeof(uint32_t));
          bad |= uint64_t{v} >= limit;
        }
      }
      if (bad) foreign::Malformed("dictionary index out of range");
      return out;
    }
  } else {
    numbers = MutableBuffer::Allocate(budget, CheckedSize(rows, sizeof(uint32_t)));
    if (nullable) {
      validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
      std::memset(validity.data(), 0, validity.size());
    }
  }
  for (int64_t i = 0; i < rows; ++i) {
    const int64_t row = skip + i;
    const bool missing = indices.IsNull(row);
    const auto j = missing ? 0 : indices.Integer(row);
    if (j < 0 || j >= entries.length) foreign::Malformed("dictionary index out of range");
    const bool present = !missing && !texts.IsNull(j);
    if (present && !key.offsets_checked) (void)texts.Bytes(j);  // Check unvalidated dictionary entries as conversion does.
    if (!direct) {
      reinterpret_cast<uint32_t*>(numbers.data())[i] = static_cast<uint32_t>(j);
      if (nullable && present) validity.data()[i / 8] |= std::byte(1u << (i % 8));
    }
    if (!present && !target.nullable) foreign::Malformed("non-nullable field contains nulls");
  }
  if (!direct) {
    out.values = std::move(numbers).Freeze();
    out.validity = std::move(validity).Freeze();
  }
  return out;
}

// A dictionary that no batch uses any more. The application's release function for its batch must not run under a lock.
using Dropped = std::vector<std::shared_ptr<const NestedColumns>>;

// Whether the grouping should get the numbers of this batch and not its texts. A dictionary takes some work for each of its
// entries: a look at the offsets, and a table in every context. Beside few rows that takes longer than their texts do.
bool UsesDictionary(SourceKey& key, const ArrowArray& entries, int64_t rows, Dropped& dropped) {
  constexpr uint64_t kEntriesPerRow = 32;
  if (entries.length <= 0 || entries.length > UINT32_MAX) {
    if (key.dictionary) dropped.push_back(std::move(key.dictionary));
    key = {.column = key.column};
    return false;
  }
  if (entries.n_buffers != 3 || !entries.buffers) return true;  // ReadKey refuses it.
  const SourceKey::Entries found{entries.buffers[1], entries.buffers[2], entries.offset, entries.length};
  if (key.entries != found) {
    if (key.dictionary) dropped.push_back(std::move(key.dictionary));
    key = {.column = key.column, .entries = found};
  }
  if (key.dictionary) return true;
  key.rows += static_cast<uint64_t>(rows);
  return static_cast<uint64_t>(entries.length) / kEntriesPerRow <= key.rows;
}

// Read the other columns in the usual way. Even if there are none, ReadArray checks the record batch itself
// and takes ownership of it. The key columns borrow from that same owner.
std::optional<Batch> ReadGroups(const ArrowSchema& schema, Owned<ArrowArray>& whole, Owned<ArrowArray>& part,
                                const Schema& native, SourceRead& read, std::shared_ptr<void>& owner, Dropped& dropped) {
  const auto all = whole.value;
  if (all.length <= 0 || std::strcmp(schema.format, "+s") || all.n_children != schema.n_children || !all.children) return {};
  std::vector<SourceKey*> keys;
  for (auto& key : read.keys) {
    const auto* dictionary = schema.children[key.column]->dictionary;
    if (!dictionary) continue;
    const std::string_view format = dictionary->format;
    if (format != "u" && format != "U" && format != "z" && format != "Z") continue;
    const auto* column = all.children[key.column];
    if (!column || !column->dictionary || !UsesDictionary(key, *column->dictionary, all.length, dropped)) continue;
    if (keys.empty()) keys.resize(native.fields.size());
    keys[key.column] = &key;
  }
  if (keys.empty()) return {};
  std::vector<size_t> rest;
  std::vector<ArrowSchema*> fields;
  for (size_t c = 0; c < keys.size(); ++c) {
    if (keys[c]) continue;
    rest.push_back(c);
    fields.push_back(schema.children[c]);
  }
  TakeColumns(schema, rest, whole, part);
  auto selected = schema;
  selected.children = fields.data();
  selected.n_children = static_cast<int64_t>(fields.size());
  const auto others = ReadArray(&selected, &part.value, &owner);
  BudgetResource scratch(read.budget);
  const auto imported = ImportBatch(read.budget, &scratch, others, false);
  std::pmr::vector<Column> columns(&scratch);
  columns.reserve(keys.size());
  for (size_t c = 0, j = 0; c < keys.size(); ++c) {
    if (auto* key = keys[c])
      columns.push_back(ReadKey(*schema.children[c], *all.children[c], native.fields[c], all.offset, all.length, owner, read.budget, *key));
    else columns.push_back(Columns(imported)[j++]);
  }
  read.bound = true;
  return MakeUncheckedBatch(read.budget, native, all.length, columns);
}

class ImportedStream final : public BatchSource, public QueryReads {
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
  std::optional<Batch> Next() override { return Read(nullptr); }
  std::optional<Batch> NextForQuery(SourceRead& read) override { return Read(&read); }
  std::optional<Batch> Read(SourceRead* read) {
    // Only get_next is code of the application here. What the stream lets go of at its end is released once the query
    // knows of the end.
    const ApplicationCall engine(false);
    // Declared first, so that they release after mutex_ is unlocked.
    Detached detached;
    Owned<ArrowArray> next, part, other;
    std::shared_ptr<void> owner;
    Dropped dropped;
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
      auto part_schema = c_schema.value;  // Not an owner.
      if (columns_) {
        TakeColumns(c_schema.value, *columns_, next, part);
        part_schema.n_children = static_cast<int64_t>(schemas_.size());
        part_schema.children = schemas_.data();
      }
      auto& array = columns_ ? part : next;
      if (read && !read->keys.empty())
        if (auto batch = ReadGroups(part_schema, array, other, schema_, *read, owner, dropped)) return batch;
      return ReadArray(&part_schema, &array.value, &owner, !read || !read->reader_checks);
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
  void FindSchemas() {
    if (columns_)
      for (const auto c : *columns_) schemas_.push_back(c_schema.value.release ? c_schema.value.children[c] : nullptr);
  }
  const Schema schema_;
  std::optional<std::vector<std::size_t>> columns_;  // All, if there is no list.
  std::vector<ArrowSchema*> schemas_;                // Of the columns in it.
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
