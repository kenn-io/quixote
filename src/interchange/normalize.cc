// SPDX-License-Identifier: MIT
// Arrow layouts the engine stores differently: string and binary views, fixed-size
// binary, float16 and dictionary-encoded columns. Import converts their values to the
// engine's layout (utf8, binary, float32 or the dictionary's value type); other
// columns pass through without copying.
//
// Converted columns come from foreign producers, so their buffers are read through
// byte copies (no alignment is assumed) and every offset, view reference and
// dictionary index is range-checked before any bytes are copied.
#include <bit>
#include <cmath>
#include <cstring>
#include <deque>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "interchange/internal.h"

namespace quixote::detail::interop {
namespace {

[[noreturn]] void Malformed(const std::string& what) {
  throw EngineError(ErrorCode::Invalid, "invalid Arrow array: " + what);
}

// Live schema, format and children all the way down, before anything traverses them.
void CheckSchemaTree(const ArrowSchema* schema, int depth) {
  if (!schema || !schema->release || !schema->format) Malformed("released or missing schema");
  if (depth > 64) Malformed("schema nesting exceeds 64 levels");
  if (schema->n_children < 0 || (schema->n_children > 0 && !schema->children)) Malformed("invalid schema children");
  for (int64_t i = 0; i < schema->n_children; ++i) CheckSchemaTree(schema->children[i], depth + 1);
  if (schema->dictionary) CheckSchemaTree(schema->dictionary, depth + 1);
}

bool HasExtension(const ArrowSchema* schema) {
  return schema->metadata && ArrowMetadataHasKey(schema->metadata, ArrowCharView("ARROW:extension:name"));
}

// The format a converted column takes, or empty when the column imports as it is.
std::string TargetFormat(const ArrowSchema* field) {
  if (!field || !field->format) return {};
  const ArrowSchema* values = field->dictionary ? field->dictionary : field;
  if (!values->format) return {};
  const std::string_view format = values->format;
  if (format == "vu") return "u";
  if (format == "vz" || format.substr(0, 2) == "w:") return "z";
  if (format == "e") return "f";
  if (field->dictionary) return std::string(format);
  return {};
}

bool NodeNeedsNormalize(const ArrowSchema* schema) {
  if (!schema || !schema->format) return false;
  if (!TargetFormat(schema).empty()) return true;
  for (int64_t i = 0; i < schema->n_children; ++i)
    if (NodeNeedsNormalize(schema->children[i])) return true;
  return false;
}

void CheckCode(ArrowErrorCode code, const char* what) {
  if (code != NANOARROW_OK) throw EngineError(ErrorCode::Invalid, std::string("cannot convert Arrow ") + what);
}

// Writes `field` with the converted format into `out`, keeping its name, nullability and metadata.
void ConvertField(const ArrowSchema* field, const std::string& format, ArrowSchema* out,
                  bool preserve_non_null = false) {
  if (HasExtension(field) || (field->dictionary && HasExtension(field->dictionary)))
    throw EngineError(ErrorCode::NotImplemented, "extension types are unsupported");
  if (const auto* values = field->dictionary) {
    if (values->n_children != 0 || values->dictionary || std::string_view(values->format) == "n")
      throw EngineError(ErrorCode::NotImplemented, "nested, null or dictionary-encoded dictionary values are unsupported");
  }
  ArrowSchemaInit(out);
  try {
    CheckCode(ArrowSchemaSetFormat(out, format.c_str()), "schema");
    CheckCode(ArrowSchemaSetName(out, field->name ? field->name : ""), "schema");
    CheckCode(ArrowSchemaSetMetadata(out, field->metadata), "schema metadata");
    // A dictionary column is null where its index or the value it selects is null,
    // except a non-nullable map key keeps its non-nullable flag and rejects actual null keys on import.
    const int64_t flags = preserve_non_null && !(field->flags & ARROW_FLAG_NULLABLE)
                              ? 0
                              : (field->flags | (field->dictionary ? field->dictionary->flags : 0));
    out->flags = flags & ARROW_FLAG_NULLABLE;
  } catch (...) {
    out->release(out);
    throw;
  }
}

// IEEE 754 binary16 to binary32, exact for every value including subnormals.
float HalfToFloat(uint16_t half) {
  const uint32_t sign = static_cast<uint32_t>(half & 0x8000u) << 16;
  const uint32_t exponent = (half >> 10) & 0x1fu, mantissa = half & 0x3ffu;
  uint32_t bits;
  if (exponent == 0) {
    if (mantissa == 0) return std::bit_cast<float>(sign);
    const float value = std::ldexp(static_cast<float>(mantissa), -24);  // subnormal: mantissa * 2^-24
    return sign ? -value : value;
  }
  if (exponent == 31) bits = sign | 0x7f800000u | (mantissa << 13);  // infinity or NaN
  else bits = sign | ((exponent + 112) << 23) | (mantissa << 13);
  return std::bit_cast<float>(bits);
}

template <class T>
T Load(const void* base, int64_t index) {
  T value;
  std::memcpy(&value, static_cast<const uint8_t*>(base) + static_cast<size_t>(index) * sizeof(T), sizeof(T));
  return value;
}

// One foreign column of a converted layout, read without trusting alignment or references.
class Source {
 public:
  Source(const ArrowSchema* schema, const ArrowArray* array) : array_(array) {
    ArrowError error{};
    if (ArrowSchemaViewInit(&schema_, schema, &error) != NANOARROW_OK) Malformed(error.message);
    if (!array || !array->release) Malformed("released or missing array");
    if (array->length < 0 || array->offset < 0 || array->length > std::numeric_limits<int64_t>::max() - array->offset)
      Malformed("negative or overflowing length or offset");
    if (array->null_count < -1 || array->null_count > array->length) Malformed("invalid null count");
    if (schema->n_children != 0)
      throw EngineError(ErrorCode::NotImplemented, "nested dictionary values are unsupported");
    if (array->n_children != 0) Malformed("unexpected children");
    end_ = array->offset + array->length;
    // Every element address (and the closing offset) must fit in the address space.
    const int64_t bits = schema_.layout.element_size_bits[1];
    if (bits > 0 && end_ >= std::numeric_limits<int64_t>::max() / bits) Malformed("array extent overflows");
    const bool view = Type() == NANOARROW_TYPE_STRING_VIEW || Type() == NANOARROW_TYPE_BINARY_VIEW;
    const bool offsets = Type() == NANOARROW_TYPE_STRING || Type() == NANOARROW_TYPE_BINARY ||
                         Type() == NANOARROW_TYPE_LARGE_STRING || Type() == NANOARROW_TYPE_LARGE_BINARY;
    const int64_t fixed = view ? 2 : offsets ? 3 : 2;
    if (array->n_buffers < fixed || (view && array->n_buffers < 3)) Malformed("too few buffers");
    if (!array->buffers) Malformed("missing buffers");
    if (view) {
      // Data buffers sit between the views and the trailing buffer of their sizes.
      variadic_ = array->n_buffers - 3;
      sizes_ = array->buffers[array->n_buffers - 1];
      if (variadic_ > 0 && !sizes_) Malformed("missing view buffer sizes");
    } else if (array->n_buffers != fixed) {
      Malformed("unexpected buffer count");
    }
    if (array->null_count > 0 && !array->buffers[0]) Malformed("null count without a validity buffer");
    if (array->length > 0 && !array->buffers[1]) Malformed("missing value buffer");
    if (offsets && array->length > 0) {
      if (FirstOffset() < 0 || LastOffset() < FirstOffset()) Malformed("invalid offsets");
      // Data is needed only when the offsets reference bytes; empty values use a static buffer.
      if (!array->buffers[2] && LastOffset() > FirstOffset()) Malformed("missing data buffer");
    }
  }

  // Storage type: a dictionary column's indexes, otherwise its values.
  ArrowType Type() const { return schema_.storage_type; }
  int64_t length() const { return array_->length; }

  bool IsNull(int64_t i) const {
    const auto* validity = static_cast<const uint8_t*>(array_->buffers[0]);
    const int64_t at = array_->offset + i;
    return validity && !(validity[at / 8] & (1u << (at % 8)));
  }

  // A signed or unsigned integer (dictionary indexes, Boolean and integer values).
  int64_t Integer(int64_t i) const {
    const void* data = array_->buffers[1];
    const int64_t at = array_->offset + i;
    switch (Type()) {
      case NANOARROW_TYPE_BOOL: return (static_cast<const uint8_t*>(data)[at / 8] >> (at % 8)) & 1;
      case NANOARROW_TYPE_INT8: return Load<int8_t>(data, at);
      case NANOARROW_TYPE_UINT8: return Load<uint8_t>(data, at);
      case NANOARROW_TYPE_INT16: return Load<int16_t>(data, at);
      case NANOARROW_TYPE_UINT16: return Load<uint16_t>(data, at);
      case NANOARROW_TYPE_INT32: return Load<int32_t>(data, at);
      case NANOARROW_TYPE_UINT32: return Load<uint32_t>(data, at);
      case NANOARROW_TYPE_INT64: return Load<int64_t>(data, at);
      case NANOARROW_TYPE_UINT64: {
        const auto value = Load<uint64_t>(data, at);
        if (value > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) Malformed("dictionary index out of range");
        return static_cast<int64_t>(value);
      }
      default: Malformed("expected an integer column");
    }
  }

  uint64_t Unsigned64(int64_t i) const { return Load<uint64_t>(array_->buffers[1], array_->offset + i); }

  double Floating(int64_t i) const {
    const int64_t at = array_->offset + i;
    if (Type() == NANOARROW_TYPE_HALF_FLOAT) return HalfToFloat(Load<uint16_t>(array_->buffers[1], at));
    if (Type() == NANOARROW_TYPE_FLOAT) return Load<float>(array_->buffers[1], at);
    return Load<double>(array_->buffers[1], at);
  }

  // The 16-byte little-endian stored integer of a Decimal128 value.
  void Decimal(int64_t i, uint64_t words[2]) const {
    std::memcpy(words, static_cast<const uint8_t*>(array_->buffers[1]) + static_cast<size_t>(array_->offset + i) * 16,
                16);
  }

  // Bytes of a string, binary, view or fixed-size binary value, range-checked.
  ArrowBufferView Bytes(int64_t i) const {
    const int64_t at = array_->offset + i;
    ArrowBufferView out{};
    switch (Type()) {
      case NANOARROW_TYPE_FIXED_SIZE_BINARY: {
        const int64_t width = schema_.fixed_size;
        out.data.data = static_cast<const uint8_t*>(array_->buffers[1]) + static_cast<size_t>(at) * width;
        out.size_bytes = width;
        return out;
      }
      case NANOARROW_TYPE_STRING: case NANOARROW_TYPE_BINARY:
      case NANOARROW_TYPE_LARGE_STRING: case NANOARROW_TYPE_LARGE_BINARY: {
        const int64_t start = Offset(at), stop = Offset(at + 1);
        if (start < FirstOffset() || stop < start || stop > LastOffset()) Malformed("offsets out of range");
        static constexpr uint8_t kEmpty[1] = {0};
        out.data.data = start == stop ? kEmpty : static_cast<const uint8_t*>(array_->buffers[2]) + start;
        out.size_bytes = stop - start;
        return out;
      }
      case NANOARROW_TYPE_STRING_VIEW: case NANOARROW_TYPE_BINARY_VIEW: return View(i);
      default: Malformed("expected a byte-string column");
    }
  }

  // Bytes of a string or binary view, range-checked.
  [[gnu::always_inline]] ArrowBufferView View(int64_t i) const {
    const auto* entry = static_cast<const uint8_t*>(array_->buffers[1]) + static_cast<size_t>(array_->offset + i) * 16;
    const int32_t size = Load<int32_t>(entry, 0);
    ArrowBufferView out{};
    if (size < 0) Malformed("negative view length");
    if (size <= 12) {
      out.data.data = entry + 4;
    } else {
      const int32_t buffer = Load<int32_t>(entry, 2), offset = Load<int32_t>(entry, 3);
      if (buffer < 0 || buffer >= variadic_ || offset < 0 || !array_->buffers[2 + buffer] ||
          static_cast<int64_t>(offset) + size > Load<int64_t>(sizes_, buffer))
        Malformed("view reference out of range");
      out.data.data = static_cast<const uint8_t*>(array_->buffers[2 + buffer]) + offset;
    }
    out.size_bytes = size;
    return out;
  }

 private:
  bool LargeOffsets() const {
    return Type() == NANOARROW_TYPE_LARGE_STRING || Type() == NANOARROW_TYPE_LARGE_BINARY;
  }
  int64_t Offset(int64_t at) const {
    return LargeOffsets() ? Load<int64_t>(array_->buffers[1], at) : Load<int32_t>(array_->buffers[1], at);
  }
  int64_t FirstOffset() const { return Offset(array_->offset); }
  int64_t LastOffset() const { return Offset(end_); }

  ArrowSchemaView schema_{};
  const ArrowArray* array_;
  int64_t end_ = 0;
  int64_t variadic_ = 0;
  const void* sizes_ = nullptr;
};

bool IsByteString(ArrowType type) {
  switch (type) {
    case NANOARROW_TYPE_STRING: case NANOARROW_TYPE_LARGE_STRING: case NANOARROW_TYPE_STRING_VIEW:
    case NANOARROW_TYPE_BINARY: case NANOARROW_TYPE_LARGE_BINARY: case NANOARROW_TYPE_BINARY_VIEW:
    case NANOARROW_TYPE_FIXED_SIZE_BINARY:
      return true;
    default:
      return false;
  }
}

// The sizing pass checked every reference and reserved the full output.
// StartAppending wrote the first offset. Null rows repeat the previous end.
template <class Offset, bool PaddedViews = false>
void AppendBytes(const Source& values, int64_t rows, int64_t nulls, ArrowArray* built,
                 const auto& value_index, const auto& check_cancelled) {
  uint8_t* validity = nullptr;
  if (nulls) {
    ArrowBitmap* bitmap = ArrowArrayValidityBitmap(built);
    CheckCode(ArrowBitmapReserve(bitmap, rows), "array");
    validity = bitmap->buffer.data;
    std::memset(validity, 0, static_cast<size_t>((rows + 7) / 8));
    bitmap->size_bits = rows;
    bitmap->buffer.size_bytes = (rows + 7) / 8;
  }
  ArrowBuffer* offsets = ArrowArrayBuffer(built, 1);
  ArrowBuffer* data = ArrowArrayBuffer(built, 2);
  auto* out_offsets = offsets->data + offsets->size_bytes;
  uint8_t* out = data->data;
  Offset end = 0;
  for (int64_t row = 0; row < rows; ++row) {
    check_cancelled(row);
    bool null;
    const int64_t j = value_index(row, null);
    if (!null) {
      const auto view = PaddedViews ? values.View(j) : values.Bytes(j);
      // Only direct views have 12 readable inline bytes and a padded destination.
      if (PaddedViews && view.size_bytes <= 12) std::memcpy(out + end, view.data.data, 12);
      else if (view.size_bytes) std::memcpy(out + end, view.data.data, static_cast<size_t>(view.size_bytes));
      end += static_cast<Offset>(view.size_bytes);
      if (validity) validity[row / 8] |= static_cast<uint8_t>(1u << (row % 8));
    }
    std::memcpy(out_offsets + static_cast<size_t>(row) * sizeof(end), &end, sizeof(end));
  }
  offsets->size_bytes += rows * static_cast<int64_t>(sizeof(end));
  data->size_bytes += end;
  built->length = rows;
  built->null_count = nulls;
}

// Appends every value of `array` (described by `field`) to a new array of `target`.
uint64_t ConvertColumn(const ArrowSchema* field, const ArrowArray* array, const ArrowSchema* target, ArrowArray* out,
                       const NormalizeLimits& limits) {
  if (!array || !array->release) Malformed("released or missing column");
  if (static_cast<bool>(field->dictionary) != static_cast<bool>(array->dictionary))
    Malformed("dictionary present in only one of schema and array");
  // Without a dictionary, the column's own values are converted.
  std::unique_ptr<Source> indexes;
  if (field->dictionary) indexes = std::make_unique<Source>(field, array);
  const Source values(field->dictionary ? field->dictionary : field, field->dictionary ? array->dictionary : array);
  const int64_t rows = array->length;
  const auto value_index = [&](int64_t row, bool& null) -> int64_t {
    if (!indexes) {
      null = values.IsNull(row);
      return row;
    }
    null = indexes->IsNull(row);
    if (null) return 0;
    const int64_t j = indexes->Integer(row);
    if (j < 0 || j >= values.length()) Malformed("dictionary index out of range");
    null = values.IsNull(j);
    return j;
  };
  const auto check_cancelled = [&](int64_t row) {
    if (limits.cancelled && row % 65536 == 0 && limits.cancelled())
      throw EngineError(ErrorCode::Cancelled, "conversion was cancelled");
  };

  // Size the output before allocating it, with checked arithmetic.
  const bool bytes = IsByteString(values.Type());
  const bool direct_views = !indexes && (values.Type() == NANOARROW_TYPE_STRING_VIEW ||
                                         values.Type() == NANOARROW_TYPE_BINARY_VIEW);
  const std::string_view target_format = target->format;
  const bool large = target_format == "U" || target_format == "Z";
  uint64_t output = 0;
  uint64_t data_bytes = 0;
  uint64_t padding = 0;
  int64_t nulls = 0;
  const uint8_t* inline_views = nullptr;
  bool single_byte = true;
  const auto charge = [&](uint64_t amount) {
    if (__builtin_add_overflow(output, amount, &output) || output > limits.max_bytes)
      throw EngineError(ErrorCode::ResourceLimit, "converted Arrow column exceeds the memory limit");
  };
  const auto product = [&](uint64_t count, uint64_t width) {
    uint64_t total;
    if (__builtin_mul_overflow(count, width, &total))
      throw EngineError(ErrorCode::ResourceLimit, "converted Arrow column exceeds the memory limit");
    return total;
  };
  charge(static_cast<uint64_t>(rows) / 8 + 1);
  if (bytes) {
    charge(product(static_cast<uint64_t>(rows) + 1, large ? 8 : 4));
    // Short non-null views need only the length and the twelve inline bytes.
    // Check every length before taking this path. A negative length, like a
    // reference to another buffer, goes through the full validation below.
    if (direct_views && rows && !array->buffers[0] && !limits.cancelled) {
      inline_views = static_cast<const uint8_t*>(array->buffers[1]) + array->offset * 16;
      for (int64_t row = 0; row < rows; ++row) {
        const auto size = Load<uint32_t>(inline_views + row * 16, 0);
        if (size > 12) {
          inline_views = nullptr;
          data_bytes = 0;
          break;
        }
        single_byte &= size == 1;
        data_bytes += size;  // Source checked the larger 16-byte input extent.
      }
    }
    if (direct_views && !inline_views) {
      for (int64_t row = 0; row < rows; ++row) {
        check_cancelled(row);
        if (values.IsNull(row)) {
          ++nulls;
          continue;
        }
        const auto size = static_cast<uint64_t>(values.View(row).size_bytes);
        if (__builtin_add_overflow(data_bytes, size, &data_bytes))
          throw EngineError(ErrorCode::ResourceLimit, "converted Arrow column exceeds the memory limit");
      }
    }
    if (direct_views) {
      charge(data_bytes);
    } else {
      for (int64_t row = 0; row < rows; ++row) {
        check_cancelled(row);
        bool null;
        const int64_t j = value_index(row, null);
        if (null) {
          ++nulls;
          continue;
        }
        const auto size = static_cast<uint64_t>(values.Bytes(j).size_bytes);
        charge(size);
        data_bytes += size;
      }
    }
    const uint64_t max_offset = large ? std::numeric_limits<int64_t>::max() : std::numeric_limits<int32_t>::max();
    if (data_bytes > max_offset)
      throw EngineError(ErrorCode::Invalid, "cannot convert Arrow value (byte offsets overflow)");
    if (direct_views && !(inline_views && single_byte)) {
      padding = 12;  // The last inline store can extend beyond the logical end.
      charge(padding);
    }
  } else {
    charge(product(static_cast<uint64_t>(rows), 16));  // at most a Decimal128 per row
  }

  ArrowError error{};
  Owned<ArrowArray> built;
  Check(ArrowArrayInitFromSchema(&built.value, target, &error), error);
  CheckCode(ArrowArrayStartAppending(&built.value), "array");
  // Reserve exactly what was charged, so appending never grows a buffer past it.
  CheckCode(ArrowArrayReserve(&built.value, rows), "array");
  if (bytes) {
    CheckCode(ArrowBufferReserve(ArrowArrayBuffer(&built.value, 2), static_cast<int64_t>(data_bytes + padding)), "array");
    if (inline_views) {
      auto* offsets = ArrowArrayBuffer(&built.value, 1);
      auto* data = ArrowArrayBuffer(&built.value, 2);
      if (single_byte) {
        // Flag columns have consecutive offsets and no overlapping stores.
        for (int64_t row = 0; row < rows; ++row) {
          data->data[row] = inline_views[row * 16 + 4];
          const int32_t end = static_cast<int32_t>(row + 1);
          std::memcpy(offsets->data + (row + 1) * 4, &end, 4);
        }
      } else {
        int32_t end = 0;
        for (int64_t row = 0; row < rows; ++row) {
          const auto* entry = inline_views + row * 16;
          std::memcpy(data->data + end, entry + 4, 12);
          end += Load<int32_t>(entry, 0);
          std::memcpy(offsets->data + (row + 1) * 4, &end, 4);
        }
      }
      offsets->size_bytes += rows * 4;
      data->size_bytes = static_cast<int64_t>(data_bytes);
      built.value.length = rows;
      built.value.null_count = 0;
    } else if (direct_views)
      AppendBytes<int32_t, true>(values, rows, nulls, &built.value, value_index, check_cancelled);
    else if (large)
      AppendBytes<int64_t>(values, rows, nulls, &built.value, value_index, check_cancelled);
    else
      AppendBytes<int32_t>(values, rows, nulls, &built.value, value_index, check_cancelled);
    Check(ArrowArrayFinishBuildingDefault(&built.value, &error), error);
    built.MoveTo(out);
    return output;
  }
  ArrowSchemaView target_view{};
  Check(ArrowSchemaViewInit(&target_view, target, &error), error);
  for (int64_t row = 0; row < rows; ++row) {
    check_cancelled(row);
    bool null;
    const int64_t j = value_index(row, null);
    if (null) {
      CheckCode(ArrowArrayAppendNull(&built.value, 1), "value");
      continue;
    }
    switch (values.Type()) {
      case NANOARROW_TYPE_HALF_FLOAT: case NANOARROW_TYPE_FLOAT: case NANOARROW_TYPE_DOUBLE:
        CheckCode(ArrowArrayAppendDouble(&built.value, values.Floating(j)), "value");
        break;
      case NANOARROW_TYPE_UINT64:
        CheckCode(ArrowArrayAppendUInt(&built.value, values.Unsigned64(j)), "value");
        break;
      case NANOARROW_TYPE_BOOL: case NANOARROW_TYPE_INT8: case NANOARROW_TYPE_UINT8: case NANOARROW_TYPE_INT16:
      case NANOARROW_TYPE_UINT16: case NANOARROW_TYPE_INT32: case NANOARROW_TYPE_UINT32: case NANOARROW_TYPE_INT64:
        CheckCode(ArrowArrayAppendInt(&built.value, values.Integer(j)), "value");
        break;
      case NANOARROW_TYPE_DECIMAL128: {
        ArrowDecimal decimal;
        ArrowDecimalInit(&decimal, 128, target_view.decimal_precision, target_view.decimal_scale);
        values.Decimal(j, decimal.words);
        CheckCode(ArrowArrayAppendDecimal(&built.value, &decimal), "value");
        break;
      }
      default:
        throw EngineError(ErrorCode::NotImplemented,
                          std::string("unsupported dictionary value type: ") + ArrowTypeString(values.Type()));
    }
  }
  Check(ArrowArrayFinishBuildingDefault(&built.value, &error), error);
  built.MoveTo(out);
  return output;
}

// Owns the caller's array and any converted nodes; unconverted nodes are shallow
// copies kept alive by the caller's array.
struct Wrapper {
  ArrowArray original{};
  bool root_converted = false;
  std::deque<ArrowArray> converted;            // released here
  std::vector<ArrowArray*> converted_sources;  // replaced nodes inside `original`
  std::deque<ArrowArray> shallow;              // non-owning shallow copies (NoRelease)
  std::deque<std::vector<ArrowArray*>> child_lists;
  Wrapper() = default;
  Wrapper(const Wrapper&) = delete;
  Wrapper& operator=(const Wrapper&) = delete;
  ~Wrapper() {
    for (auto& array : converted) Release(&array);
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

void NormalizeSchemaNode(const ArrowSchema* orig, ArrowSchema* dest, bool is_map_key = false) {
  if (const auto format = TargetFormat(orig); !format.empty()) {
    ArrowSchema converted;
    ConvertField(orig, format, &converted, is_map_key);
    dest->release(dest);
    std::memcpy(dest, &converted, sizeof(ArrowSchema));  // the parent frees the slot itself
    return;
  }
  const bool is_map = orig->format && std::string_view(orig->format) == "+m";
  if (is_map && orig->n_children == 1 && orig->children[0] && !orig->children[0]->dictionary &&
      orig->children[0]->format && std::string_view(orig->children[0]->format) == "+s" &&
      orig->children[0]->n_children == 2) {
    NormalizeSchemaNode(orig->children[0]->children[0], dest->children[0]->children[0], /*is_map_key=*/true);
    NormalizeSchemaNode(orig->children[0]->children[1], dest->children[0]->children[1], /*is_map_key=*/false);
    return;
  }
  for (int64_t i = 0; i < orig->n_children; ++i)
    NormalizeSchemaNode(orig->children[i], dest->children[i], /*is_map_key=*/false);
}

ArrowArray* NormalizeNode(const ArrowSchema* schema, const ArrowSchema* normalized, ArrowArray* array,
                          Wrapper& wrapper, NormalizeLimits& remaining, uint64_t& total_converted,
                          ArrowArray* root_out) {
  if (!array || !array->release) Malformed("released or missing array");
  if (!TargetFormat(schema).empty()) {
    ArrowArray& built = wrapper.converted.emplace_back();
    const uint64_t bytes = ConvertColumn(schema, array, normalized, &built, remaining);
    total_converted += bytes;
    remaining.max_bytes -= bytes;
    if (root_out) {
      wrapper.root_converted = true;
      *root_out = built;
      return root_out;
    }
    wrapper.converted_sources.push_back(array);
    return &built;
  }
  if (!NodeNeedsNormalize(schema)) {
    if (root_out) {
      *root_out = *array;
      return root_out;
    }
    ArrowArray& shallow = wrapper.shallow.emplace_back(*array);
    shallow.release = NoRelease;
    return &shallow;
  }
  if (array->n_children != schema->n_children || (array->n_children && !array->children))
    Malformed("child count differs from schema");
  auto& children = wrapper.child_lists.emplace_back();
  children.reserve(static_cast<size_t>(array->n_children));
  for (int64_t i = 0; i < array->n_children; ++i) {
    if (!array->children[i] || !array->children[i]->release) Malformed("missing or released child array");
    children.push_back(NormalizeNode(schema->children[i], normalized->children[i], array->children[i],
                                     wrapper, remaining, total_converted, nullptr));
  }
  if (root_out) {
    *root_out = *array;
    root_out->children = children.data();
    return root_out;
  }
  ArrowArray& shallow = wrapper.shallow.emplace_back(*array);
  shallow.children = children.data();
  shallow.release = NoRelease;
  return &shallow;
}

}  // namespace

bool NeedsNormalize(const ArrowSchema* schema) {
  if (!schema) return false;
  CheckSchemaTree(schema, 0);
  return NodeNeedsNormalize(schema);
}

void NormalizeSchema(const ArrowSchema* schema, ArrowSchema* out) {
  CheckSchemaTree(schema, 0);
  Owned<ArrowSchema> copy;
  ArrowError error{};
  Check(ArrowSchemaDeepCopy(schema, &copy.value), error);
  NormalizeSchemaNode(schema, &copy.value);
  copy.MoveTo(out);
}

uint64_t NormalizeArray(const ArrowSchema* schema, const ArrowSchema* normalized, ArrowArray* array, ArrowArray* out,
                        const NormalizeLimits& limits) {
  if (!array || !array->release) Malformed("released or missing array");
  auto wrapper = std::make_unique<Wrapper>();
  uint64_t converted = 0;
  NormalizeLimits remaining = limits;
  NormalizeNode(schema, normalized, array, *wrapper, remaining, converted, out);
  // Take ownership only after every conversion succeeded.
  wrapper->original = *array;
  array->release = nullptr;
  out->release = ReleaseWrapper;
  out->private_data = wrapper.release();
  return converted;
}

void ReleaseConvertedSources(ArrowArray* normalized) noexcept {
  if (!normalized->release) return;
  auto& wrapper = *static_cast<Wrapper*>(normalized->private_data);
  if (wrapper.root_converted) {
    Release(&wrapper.original);
    return;
  }
  // The C data interface lets a consumer release a child on its own; the
  // parent's release then skips it. Unconverted children stay alive.
  for (ArrowArray* source : wrapper.converted_sources) Release(source);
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
