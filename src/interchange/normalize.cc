// SPDX-License-Identifier: MIT
// Arrow layouts the engine stores differently: string and binary views, fixed-size
// binary, float16 and dictionary-encoded columns. Import converts their values to the
// engine's layout (utf8, binary, float32 or the dictionary's value type); other
// columns pass through without copying.
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "interchange/internal.h"

namespace quixote::detail::interop {
namespace {

// The format a converted column takes, or empty when the column imports as it is.
std::string TargetFormat(const ArrowSchema* field) {
  const ArrowSchema* values = field->dictionary ? field->dictionary : field;
  const std::string_view format = values->format ? values->format : "";
  std::string target;
  if (format == "vu") target = "u";
  else if (format == "vz" || format.substr(0, 2) == "w:") target = "z";
  else if (format == "e") target = "f";
  else if (field->dictionary) target = std::string(format);
  return target;
}

std::vector<const ArrowSchema*> Columns(const ArrowSchema* schema) {
  if (schema->format && std::string_view(schema->format) == "+s") {
    std::vector<const ArrowSchema*> fields;
    for (int64_t i = 0; schema->children && i < schema->n_children; ++i)
      if (schema->children[i]) fields.push_back(schema->children[i]);
    return fields;
  }
  return {schema};
}

void CheckCode(ArrowErrorCode code, const char* what) {
  if (code != NANOARROW_OK) throw EngineError(ErrorCode::Invalid, std::string("cannot convert Arrow ") + what);
}

// Writes `field` with the converted format into `out`, keeping its name, nullability and metadata.
void ConvertField(const ArrowSchema* field, const std::string& format, ArrowSchema* out) {
  ArrowSchemaInit(out);
  try {
    CheckCode(ArrowSchemaSetFormat(out, format.c_str()), "schema");
    CheckCode(ArrowSchemaSetName(out, field->name ? field->name : ""), "schema");
    CheckCode(ArrowSchemaSetMetadata(out, field->metadata), "schema metadata");
    out->flags = field->flags & ARROW_FLAG_NULLABLE;
  } catch (...) {
    out->release(out);
    throw;
  }
}

// Appends every value of `array` (described by `field`) to a new array of `target`.
void ConvertColumn(const ArrowSchema* field, const ArrowArray* array, const ArrowSchema* target, ArrowArray* out) {
  struct ViewOwner {
    ArrowArrayView value{};
    ~ViewOwner() { ArrowArrayViewReset(&value); }
  } view;
  ArrowError error{};
  Check(ArrowArrayViewInitFromSchema(&view.value, field, &error), error);
  Check(ArrowArrayViewSetArray(&view.value, array, &error), error);
  Owned<ArrowArray> built;
  Check(ArrowArrayInitFromSchema(&built.value, target, &error), error);
  CheckCode(ArrowArrayStartAppending(&built.value), "array");
  const ArrowArrayView* values = view.value.dictionary ? view.value.dictionary : &view.value;
  for (int64_t i = 0; i < array->length; ++i) {
    int64_t j = i;
    if (!ArrowArrayViewIsNull(&view.value, i) && view.value.dictionary) {
      j = ArrowArrayViewGetIntUnsafe(&view.value, i);
      if (j < 0 || j >= values->length) throw EngineError(ErrorCode::Invalid, "dictionary index out of range");
    }
    if (ArrowArrayViewIsNull(&view.value, i) || (view.value.dictionary && ArrowArrayViewIsNull(values, j))) {
      CheckCode(ArrowArrayAppendNull(&built.value, 1), "value");
      continue;
    }
    switch (values->storage_type) {
      case NANOARROW_TYPE_STRING: case NANOARROW_TYPE_LARGE_STRING: case NANOARROW_TYPE_STRING_VIEW:
      case NANOARROW_TYPE_BINARY: case NANOARROW_TYPE_LARGE_BINARY: case NANOARROW_TYPE_BINARY_VIEW:
      case NANOARROW_TYPE_FIXED_SIZE_BINARY:
        CheckCode(ArrowArrayAppendBytes(&built.value, ArrowArrayViewGetBytesUnsafe(values, j)), "value");
        break;
      case NANOARROW_TYPE_HALF_FLOAT: case NANOARROW_TYPE_FLOAT: case NANOARROW_TYPE_DOUBLE:
        CheckCode(ArrowArrayAppendDouble(&built.value, ArrowArrayViewGetDoubleUnsafe(values, j)), "value");
        break;
      case NANOARROW_TYPE_UINT64:
        CheckCode(ArrowArrayAppendUInt(&built.value, ArrowArrayViewGetUIntUnsafe(values, j)), "value");
        break;
      case NANOARROW_TYPE_BOOL: case NANOARROW_TYPE_INT8: case NANOARROW_TYPE_UINT8: case NANOARROW_TYPE_INT16:
      case NANOARROW_TYPE_UINT16: case NANOARROW_TYPE_INT32: case NANOARROW_TYPE_UINT32: case NANOARROW_TYPE_INT64:
        CheckCode(ArrowArrayAppendInt(&built.value, ArrowArrayViewGetIntUnsafe(values, j)), "value");
        break;
      default:
        throw EngineError(ErrorCode::NotImplemented,
                          std::string("unsupported dictionary value type: ") + ArrowTypeString(values->storage_type));
    }
  }
  Check(ArrowArrayFinishBuildingDefault(&built.value, &error), error);
  built.MoveTo(out);
}

// Owns the caller's array and the converted columns; unconverted columns are shallow
// copies of the caller's children, kept alive by the caller's array.
struct Wrapper {
  ArrowArray original{};
  std::vector<ArrowArray> converted;  // released here; unconverted slots stay empty
  std::vector<ArrowArray> shallow;
  std::vector<ArrowArray*> children;
  ArrowArray single{};  // a converted non-struct array
  Wrapper() = default;
  Wrapper(const Wrapper&) = delete;
  Wrapper& operator=(const Wrapper&) = delete;
  ~Wrapper() {
    for (auto& array : converted) Release(&array);
    Release(&single);
  }
};

void ReleaseWrapper(ArrowArray* array) noexcept {
  if (!array || !array->release) return;
  auto* wrapper = static_cast<Wrapper*>(array->private_data);
  Release(&wrapper->original);
  delete wrapper;
  array->release = nullptr;
}

void NoRelease(ArrowArray* array) noexcept { array->release = nullptr; }

}  // namespace

bool NeedsNormalize(const ArrowSchema* schema) {
  for (const auto* field : Columns(schema))
    if (!TargetFormat(field).empty()) return true;
  return false;
}

void NormalizeSchema(const ArrowSchema* schema, ArrowSchema* out) {
  Owned<ArrowSchema> copy;
  Check(ArrowSchemaDeepCopy(schema, &copy.value), ArrowError{});
  const bool root = schema->format && std::string_view(schema->format) == "+s";
  for (int64_t i = 0; i < (root ? schema->n_children : 1); ++i) {
    const ArrowSchema* field = root ? schema->children[i] : schema;
    const auto format = TargetFormat(field);
    if (format.empty()) continue;
    ArrowSchema converted;
    ConvertField(field, format, &converted);
    ArrowSchema* slot = root ? copy.value.children[i] : &copy.value;
    if (root) {
      slot->release(slot);
      std::memcpy(slot, &converted, sizeof(ArrowSchema));  // the parent frees the slot itself
    } else {
      copy.value.release(&copy.value);
      copy.value = converted;
    }
  }
  copy.MoveTo(out);
}

void NormalizeArray(const ArrowSchema* schema, const ArrowSchema* normalized, ArrowArray* array, ArrowArray* out) {
  auto wrapper = std::make_unique<Wrapper>();
  const bool root = schema->format && std::string_view(schema->format) == "+s";
  if (!root) {
    ConvertColumn(schema, array, normalized, &wrapper->single);
    *out = wrapper->single;
  } else {
    wrapper->converted.resize(static_cast<size_t>(array->n_children));
    wrapper->shallow.resize(static_cast<size_t>(array->n_children));
    for (int64_t i = 0; i < array->n_children; ++i) {
      if (TargetFormat(schema->children[i]).empty()) {
        wrapper->shallow[i] = *array->children[i];
        wrapper->shallow[i].release = NoRelease;
        wrapper->children.push_back(&wrapper->shallow[i]);
      } else {
        ConvertColumn(schema->children[i], array->children[i], normalized->children[i], &wrapper->converted[i]);
        wrapper->children.push_back(&wrapper->converted[i]);
      }
    }
    *out = *array;
    out->children = wrapper->children.data();
  }
  // Take ownership only after every conversion succeeded.
  wrapper->original = *array;
  array->release = nullptr;
  out->release = ReleaseWrapper;
  out->private_data = wrapper.release();
}

void RestoreNormalized(ArrowArray* normalized, ArrowArray* original) noexcept {
  if (!normalized->release) return;
  auto* wrapper = static_cast<Wrapper*>(normalized->private_data);
  *original = wrapper->original;
  wrapper->original.release = nullptr;
  delete wrapper;
  normalized->release = nullptr;
}

}  // namespace quixote::detail::interop
