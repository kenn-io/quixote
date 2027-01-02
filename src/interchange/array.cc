// SPDX-License-Identifier: MIT
#include "internal.h"
#include "foreign.h"
#include "stack_guard.h"
#include "temporal.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"
#include <algorithm>
#include <cstring>
#include <limits>
#include <map>

namespace quixote::detail::interop {
namespace {
struct View {
  ArrowArrayView value{};
  ~View() { ArrowArrayViewReset(&value); }
};
void CheckArray(const ArrowArray* array, int buffers, int64_t children, std::size_t value_bits) {
  if (!array || !array->release || array->length < 0 || array->offset < 0 ||
      array->length > INT64_MAX - array->offset || array->null_count < -1 ||
      array->null_count > array->length || array->n_buffers != buffers ||
      !array->buffers || array->n_children != children || (children && !array->children)) {
    throw EngineError(ErrorCode::Invalid, "invalid or released Arrow array");
  }
  if (array->dictionary) throw EngineError(ErrorCode::NotImplemented, "dictionary arrays are unsupported");
  // nanoarrow computes a signed bit extent and rounds it up to eight bits.
  // Reject before that intermediate multiplication/addition, not just bytes.
  if (array->offset + array->length > (INT64_MAX - 7) / value_bits) {
    throw EngineError(ErrorCode::Invalid, "Arrow array bit extent overflows");
  }
  if (array->null_count > 0 && !array->buffers[0]) {
    throw EngineError(ErrorCode::Invalid, "nulls require a validity buffer");
  }
}
struct ArrayOwner { Owned<ArrowArray> array; };

bool HasTime(const Type& type) {
  CheckStack();
  if (type.is_time()) return true;
  if (!type.is_nested()) return false;
  for (const auto& child : type.fields())
    if (HasTime(child.type)) return true;
  return false;
}

// Validate TIME values on ranges visible through every ancestor and non-null at the leaf.
void ValidateTimes(const Field& f, const Column& c, uint64_t first, uint64_t count) {
  CheckStack();
  if (!count || !HasTime(f.type)) return;
  const auto start = c.offset + first, end = start + count;
  if (f.type.is_time()) {
    const auto day = static_cast<uint64_t>(TicksPerDay(f.type));
    const auto* raw = c.values.data();
    const auto* bits = c.validity.size() ? reinterpret_cast<const uint8_t*>(c.validity.data()) : nullptr;
    auto check = [&]<class Word>() {
      bool fit = true;
      for (auto row = start; row < end; ++row) {
        if (bits && !bits::GetBit(bits, row)) continue;
        Word value;
        std::memcpy(&value, raw + row * sizeof(Word), sizeof(Word));
        fit &= static_cast<uint64_t>(int64_t{value}) < day;
      }
      if (!fit) throw EngineError(ErrorCode::Invalid, "TIME values must be within a day");
    };
    if (f.type.id() == TypeId::kTime32) check.template operator()<int32_t>();
    else check.template operator()<int64_t>();
    return;
  }
  auto children = [&](uint64_t begin, uint64_t stop) {
    if (!c.children || begin == stop) return;
    if (f.type.has_list_offsets()) {
      const auto lo = StringOffset(c, begin), hi = StringOffset(c, stop);
      if (lo < 0 || hi < lo || static_cast<uint64_t>(hi) > c.children->length)
        throw EngineError(ErrorCode::Invalid, "list offset exceeds child length");
      ValidateTimes(f.type.fields().front(), c.children->columns.front(),
                    static_cast<uint64_t>(lo), static_cast<uint64_t>(hi - lo));
    } else {
      for (size_t i = 0; i < f.type.fields().size(); ++i)
        ValidateTimes(f.type.fields()[i], c.children->columns[i], begin, stop - begin);
    }
  };
  uint64_t begin = start;
  if (c.validity.size()) for (auto row = start; row < end; ++row) {
    if (bits::GetBit(reinterpret_cast<const uint8_t*>(c.validity.data()), row)) continue;
    children(begin, row);
    begin = row + 1;
  }
  children(begin, end);
}

struct ExportedArray {
  explicit ExportedArray(Batch value) : batch(std::move(value)) {}
  ~ExportedArray() { for (auto& child : child_values) Release(&child); }
  Batch batch;
  std::vector<const void*> buffers;
  std::vector<ArrowArray> child_values;
  std::vector<ArrowArray*> children;
};
void ReleaseExport(ArrowArray* out) noexcept {
  if (!out || !out->release) return;
  out->release = nullptr;
  try { delete static_cast<ExportedArray*>(out->private_data); } catch (...) {}
  out->private_data = nullptr;
}
}  // namespace

Batch ReadArray(const ArrowSchema* schema, ArrowArray* array, std::shared_ptr<void>* kept, bool check, bool cut, uint64_t most_bytes) {
  // The first also checks that all of the schema is there.
  if (NeedsNormalize(schema) || (cut && std::any_of(schema->children, schema->children + schema->n_children, [](const auto* c) { return c->n_children != 0; }))) {
    // Convert columns the engine stores in another layout; the caller keeps its
    // array if import fails.
    Owned<ArrowSchema> normalized_schema;
    NormalizeSchema(schema, &normalized_schema.value);
    ArrowArray normalized{};
    NormalizeArray(schema, &normalized_schema.value, array, &normalized, {.max_bytes = most_bytes, .cut = cut});
    try {
      auto batch = ReadArray(&normalized_schema.value, &normalized, kept, check);
      return batch;
    } catch (...) {
      RestoreNormalized(&normalized, array);
      throw;
    }
  }
  auto native_schema = ReadSchema(schema);
  const bool root = std::strcmp(schema->format, "+s") == 0;
  auto check_column = [](auto& self, const ArrowArray* values, const Type& type) -> void {
    if (type.is_nested()) {
      CheckArray(values, type.has_list_offsets() ? 2 : 1, type.fields().size(),
                 type.has_list_offsets() ? type.offset_width() * 8 : 1);
      for (size_t i = 0; i < type.fields().size(); ++i)
        self(self, values->children[i], type.fields()[i].type);
      return;
    }
    const bool offsets = type.has_byte_offsets();
    CheckArray(values, offsets ? 3 : 2, 0, offsets ? type.offset_width() * 8 : ValueBitWidth(type));
  };
  if (root) {
    CheckArray(array, 1, schema->n_children, 1);
    for (int64_t i = 0; i < array->n_children; ++i)
      check_column(check_column, array->children[i], native_schema.fields[i].type);
  } else {
    check_column(check_column, array, native_schema.fields[0].type);
  }
  View view; ArrowError error{};
  Check(ArrowArrayViewInitFromSchema(&view.value, schema, &error), error);
  // Minimal validation checks buffer presence and child extents without
  // dereferencing possibly unaligned foreign offsets. MakeBatch validates
  // the entire selected string range with memcpy before taking ownership.
  Check(ArrowArrayViewSetArrayMinimal(&view.value, array, &error), error);
  if (root && array->buffers[0]) {
    const uint64_t root_end = static_cast<uint64_t>(array->offset) + static_cast<uint64_t>(array->length);
    (void)CheckedSize(root_end / 8 + (root_end % 8 != 0));
    const auto* bits = static_cast<const uint8_t*>(array->buffers[0]);
    for (int64_t i = 0; i < array->length; ++i) {
      if (!bits::GetBit(bits, array->offset + i)) {
        throw EngineError(ErrorCode::NotImplemented, "null record-batch rows are unsupported");
      }
    }
  }
  auto owner = std::make_shared<ArrayOwner>();
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, UINT64_MAX);
  std::vector<Column> columns;
  // C Data exposes logical extents, not allocation capacities. Deduplicate identical
  // address/extent views here; the one release owner keeps all foreign storage alive.
  std::map<std::pair<const void*, std::size_t>, Buffer> buffers;
  auto import = [&](const void* ptr, std::size_t bytes) -> Buffer {
    if (!ptr || bytes == 0) return {};
    auto [it, fresh] = buffers.try_emplace({ptr, bytes});
    if (fresh) it->second = Buffer::Import(ledger, owner,
        {static_cast<const std::byte*>(ptr), bytes});
    return it->second;
  };
  auto read = [&](auto& self, const Type& type, const ArrowArray* child,
                  uint64_t skip, uint64_t rows) -> Column {
    if (skip > uint64_t(child->length) || rows > uint64_t(child->length) - skip)
      throw EngineError(ErrorCode::Invalid, "Arrow child is shorter than selected range");
    Column column;
    column.offset = rows ? child->offset + skip : 0;
    column.offset_width = type.offset_width();
    const uint64_t end = column.offset + rows;
    const auto bitmap_bytes = CheckedSize(end / 8 + (end % 8 != 0));
    // Some producers (DuckDB) send a bitmap also without nulls. Every query would have to read it.
    if (child->null_count != 0) column.validity = import(child->buffers[0], bitmap_bytes);
    // An empty byte array has no referenced bytes, even if its first offset
    // is nonzero. Export supplies a zero offset for this canonical empty view.
    if (!rows && type.has_byte_offsets()) return column;
    if (type.has_byte_offsets() || type.has_list_offsets()) {
      if (rows && !child->buffers[1]) throw EngineError(ErrorCode::Invalid, "missing Arrow offsets");
      column.offsets = import(child->buffers[1], CheckedSize(end + 1, column.offset_width));
      if (type.has_byte_offsets()) {
        auto last = StringOffset(column, end);
        if (last < 0) throw EngineError(ErrorCode::Invalid, "negative byte end offset");
        // Nothing says how long the values are but the last offset of the array. These rows can end before it.
        if (const auto whole = static_cast<uint64_t>(child->offset + child->length); whole != end) {
          (void)CheckedSize(whole + 1, column.offset_width);
          const auto limit = column.offset_width == 8 ? foreign::Load<int64_t>(child->buffers[1], whole) : foreign::Load<int32_t>(child->buffers[1], whole);
          if (last > limit) throw EngineError(ErrorCode::Invalid, "text offsets exceed the end of their array");
        }
        column.values = import(child->buffers[2], CheckedSize(static_cast<uint64_t>(last)));
      }
    }
    if (type.is_nested()) {
      const uint64_t length = type.has_list_offsets() ? child->children[0]->length : end;
      column.children = NestedColumns::Make(budget, type, length, [&](size_t i) {
        return self(self, type.fields()[i].type, child->children[i], 0, length);
      });
      if (type.id() == TypeId::kMap && length) {
        const auto& entries = column.children->columns.front();
        const auto& key = entries.children->columns.front();
        auto require_valid = [&](const Column& values, uint64_t offset) {
          if (values.validity.size() &&
              ArrowBitCountSet(reinterpret_cast<const uint8_t*>(values.validity.data()),
                               values.offset + offset, length) != static_cast<int64_t>(length))
            throw EngineError(ErrorCode::Invalid, "map entries and keys must be non-null");
        };
        require_valid(entries, 0);
        require_valid(key, entries.offset);
      }
    } else if (!type.has_byte_offsets()) {
      const auto bytes = type == Type::Boolean ? bitmap_bytes : CheckedSize(end, ValueBitWidth(type) / 8);
      column.values = import(child->buffers[1], bytes);
    }
    return column;
  };
  for (std::size_t i = 0; i < native_schema.fields.size(); ++i)
    columns.push_back(read(read, native_schema.fields[i].type, root ? array->children[i] : array,
                           root ? array->offset : 0, array->length));
  auto batch = (check ? MakeBatch : MakeUncheckedBatch)(budget, native_schema, array->length, columns);
  for (std::size_t i = 0; i < native_schema.fields.size(); ++i)
    ValidateTimes(native_schema.fields[i], columns[i], 0, static_cast<uint64_t>(array->length));
  // All fallible validation/allocation precedes the ownership move.
  owner->array.value = *array;
  array->release = nullptr;
  if (kept) *kept = std::move(owner);
  return batch;
}

void WriteArray(const Batch& batch, ArrowArray* out) {
  RequireCanonicalBatch(batch);
  if (batch.num_rows() > INT64_MAX) throw EngineError(ErrorCode::Invalid, "C Data row count overflows");
  auto state = std::make_unique<ExportedArray>(batch);
  auto columns = Columns(batch);
  state->buffers.push_back(nullptr);
  state->child_values.resize(columns.size());
  state->children.reserve(columns.size());
  auto write = [&](auto& self, const Type& type, const Column& column, uint64_t rows) -> ArrowArray {
    if (column.offset > INT64_MAX || rows > INT64_MAX - column.offset)
      throw EngineError(ErrorCode::Invalid, "C Data column offset overflows");
    auto child = std::make_unique<ExportedArray>(batch);
    child->buffers.push_back(column.validity.data());
    if (type.has_byte_offsets() || type.has_list_offsets()) {
      static constexpr int64_t empty = 0;
      child->buffers.push_back(column.offsets.size() ? static_cast<const void*>(column.offsets.data()) : &empty);
    }
    if (type.is_nested()) {
      child->child_values.reserve(type.fields().size());
      child->children.reserve(type.fields().size());
      for (size_t i = 0; i < type.fields().size(); ++i) {
        child->child_values.push_back(self(self, type.fields()[i].type, column.children->columns[i],
                                          column.children->length));
        child->children.push_back(&child->child_values.back());
      }
    } else child->buffers.push_back(column.values.data());
    ArrowArray array{static_cast<int64_t>(rows), column.validity.size() ? -1 : 0,
                     static_cast<int64_t>(column.offset), static_cast<int64_t>(child->buffers.size()),
                     static_cast<int64_t>(child->children.size()), child->buffers.data(),
                     child->children.data(), nullptr, ReleaseExport, child.get()};
    child.release();
    return array;
  };
  for (size_t i = 0; i < columns.size(); ++i) {
    state->child_values[i] = write(write, batch.schema().fields[i].type, columns[i], batch.num_rows());
    state->children.push_back(&state->child_values[i]);
  }
  *out = {static_cast<int64_t>(batch.num_rows()), 0, 0, 1,
    static_cast<int64_t>(columns.size()), state->buffers.data(), state->children.data(),
    nullptr, ReleaseExport, state.get()};
  state.release();
}
}  // namespace quixote::detail::interop

namespace quixote {
Batch ImportArray(ArrowSchema* schema, ArrowArray* array) {
  using namespace detail::interop;
  try {
    auto batch = ReadArray(schema, array);
    Release(schema);
    return batch;
  } catch (const EngineError& error) {
    if (error.code() == ErrorCode::NotImplemented) (void)ReadSchema(schema);  // Its error names the column.
    throw;
  }
}
void ExportArray(const Batch& batch, ArrowSchema* schema, ArrowArray* array) {
  using namespace detail::interop;
  if (!schema || !array || schema->release || array->release) {
    throw EngineError(ErrorCode::Invalid, "C Data outputs must be empty");
  }
  Owned<ArrowSchema> new_schema; Owned<ArrowArray> new_array;
  WriteSchema(batch.schema(), &new_schema.value);
  WriteArray(batch, &new_array.value);
  new_schema.MoveTo(schema); new_array.MoveTo(array);
}
}  // namespace quixote
