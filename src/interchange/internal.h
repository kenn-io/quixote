// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <span>

#include "quixote/interchange.h"
#include "quixote/error.h"
#include "nanoarrow/nanoarrow.h"
#include "scan.h"

namespace quixote::detail::interop {
template <class T> void Release(T* value) noexcept {
  if (value->release) {
    try { value->release(value); } catch (...) {}
    value->release = nullptr;
  }
}
template <class T> struct Owned {
  T value{};
  ~Owned() { Release(&value); }
  Owned() = default;
  Owned(const Owned&) = delete;
  Owned& operator=(const Owned&) = delete;
  void MoveTo(T* out) noexcept { *out = value; value.release = nullptr; }
};
void Check(int code, const ArrowError& error);
// Fails if a schema or something inside of it is released, or more than 64 levels deep. Nothing else goes down into one before.
void CheckSchemaTree(const ArrowSchema* schema);
// The error for a type that the engine does not have, in a checked schema.
[[noreturn]] void RefuseType(const ArrowSchema* schema);
// A column by itself. Errors do not name it.
Field ReadColumn(const ArrowSchema* schema);
// With `unread`, columns of such a type are not in the schema, but there. Without it, or if there is no other column, they
// are an error.
Schema ReadSchema(const ArrowSchema* schema, UnreadColumns* unread = nullptr);
void WriteSchema(const Schema& schema, ArrowSchema* out);
// Takes over the array, unless it fails. A batch keeps the array only as long as one of its buffers is from there, so
// the array of a batch without buffers is released at once. A caller that holds a lock takes the owner as well, and
// drops it later. Without `check`, nobody has looked at the offsets of the columns and at nulls where there must be none.
// What is inside of nested columns is always checked. That can take long for a few rows of a large array: with `cut`, for
// which there has to be a schema, only the items and fields of these rows are looked at, and their lists get offsets of their own.
Batch ReadArray(const ArrowSchema* schema, ArrowArray* array, std::shared_ptr<void>* owner = nullptr,
                bool check = true, bool cut = false, uint64_t most_bytes = UINT64_MAX);
// ImportStream and ImportArray without the columns that cannot be read, which go to `unread`.
std::shared_ptr<BatchSource> ImportReadable(ArrowArrayStream* stream, UnreadColumns& unread);
Batch ImportReadable(const ArrowSchema* schema, Owned<ArrowArray>& array, UnreadColumns& unread);
// Whether a source is from ImportStream and has record batches, so that SelectColumns can take it.
bool HasColumns(const BatchSource& source);
// Per-column flag (1/0) indicating which columns of an ImportStream have Arrow dictionaries.
std::vector<uint8_t> DictionaryColumns(const BatchSource& source);
// Takes over such a source, which nobody has read yet, and imports only these columns of each batch, in this order.
// Nothing looks at the others: they are not checked or converted, and no batch has them.
std::shared_ptr<BatchSource> SelectColumns(const std::shared_ptr<BatchSource>& source, std::span<const std::size_t> columns);
void WriteArray(const Batch& batch, ArrowArray* out);
// String/binary views, fixed-size binary, float16 and dictionary columns import as
// utf8, binary, float32 and the dictionary's value type, and fixed-size lists as lists (normalize.cc).
bool NeedsNormalize(const ArrowSchema* schema);
void NormalizeSchema(const ArrowSchema* schema, ArrowSchema* out);
// Bounds on one NormalizeArray call: bytes of converted storage it may allocate, and
// a cancellation check polled while converting.
struct NormalizeLimits {
  uint64_t max_bytes = UINT64_MAX;
  std::function<bool()> cancelled;
  // Leaves out the items and fields of other rows also where nothing has to be converted.
  bool cut = false;
};
// Converts `array` for `normalized` (from NormalizeSchema) and returns the bytes of
// converted storage; takes ownership of `array` only on success. Malformed buffers,
// offsets, view references or dictionary indexes fail with Invalid.
// RestoreNormalized hands the original back while `normalized` is unreleased.
uint64_t NormalizeArray(const ArrowSchema* schema, const ArrowSchema* normalized, ArrowArray* array, ArrowArray* out,
                        const NormalizeLimits& limits = {});
void RestoreNormalized(ArrowArray* normalized, ArrowArray* original) noexcept;
// Releases the caller's source of each converted column now, rather than with
// `normalized`. Afterwards RestoreNormalized returns an array fit only for release.
void ReleaseConvertedSources(ArrowArray* normalized) noexcept;
}  // namespace quixote::detail::interop
