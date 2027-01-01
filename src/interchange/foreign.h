// SPDX-License-Identifier: MIT
#pragma once
// Checked, unaligned Arrow access shared by normalization and Vortex scans.
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>

#include "interchange/internal.h"

namespace quixote::detail::interop::foreign {
[[noreturn]] inline void Malformed(const std::string& what) {
  throw EngineError(ErrorCode::Invalid, "invalid Arrow array: " + what);
}

// IEEE 754 binary16 to binary32, exact for every value including subnormals.
inline float HalfToFloat(uint16_t half) {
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
  const size_t byte_offset = static_cast<size_t>(index) * sizeof(T);
  std::memcpy(&value, static_cast<const char*>(base) + byte_offset, sizeof(T));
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
    (void)CheckedSize(static_cast<uint64_t>(array->n_buffers), sizeof(void*));
    if (view) {
      // Data buffers sit between the views and the trailing buffer of their sizes.
      variadic_ = array->n_buffers - 3;
      if (variadic_ > 0) (void)CheckedSize(static_cast<uint64_t>(variadic_), sizeof(int64_t));
      sizes_ = array->buffers[array->n_buffers - 1];
      if (variadic_ > 0 && !sizes_) Malformed("missing view buffer sizes");
    } else if (array->n_buffers != fixed) {
      Malformed("unexpected buffer count");
    }
    if (array->null_count > 0 && !array->buffers[0]) Malformed("null count without a validity buffer");
    if (array->length > 0 && !array->buffers[1]) Malformed("missing value buffer");
    const uint64_t uend = static_cast<uint64_t>(end_);
    if (array->buffers[0]) (void)CheckedSize(uend / 8 + (uend % 8 != 0));
    if (offsets) {
      (void)CheckedSize(uend + 1, LargeOffsets() ? 8 : 4);
    } else if (view) {
      (void)CheckedSize(uend, 16);
    } else if (Type() == NANOARROW_TYPE_FIXED_SIZE_BINARY) {
      if (schema_.fixed_size < 0) Malformed("negative fixed-size binary width");
      (void)CheckedSize(uend, static_cast<uint64_t>(schema_.fixed_size));
    } else if (Type() == NANOARROW_TYPE_BOOL) {
      (void)CheckedSize(uend / 8 + (uend % 8 != 0));
    } else if (bits > 0) {
      (void)CheckedSize(uend, static_cast<uint64_t>(bits / 8));
    }
    if (offsets && array->length > 0) {
      const int64_t first = FirstOffset(), last = LastOffset();
      if (first < 0 || last < first) Malformed("invalid offsets");
      (void)CheckedSize(static_cast<uint64_t>(last));
      // Data is needed only when the offsets reference bytes; empty values use a static buffer.
      if (!array->buffers[2] && last > first) Malformed("missing data buffer");
    }
  }

  // Storage type: a dictionary column's indexes, otherwise its values.
  ArrowType Type() const { return schema_.storage_type; }
  int64_t length() const { return array_->length; }
  bool has_validity() const { return array_->buffers[0] != nullptr; }
  int64_t width() const { return schema_.layout.element_size_bits[1] / 8; }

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

  const uint8_t* ViewEntry(int64_t i) const {
    return static_cast<const uint8_t*>(array_->buffers[1]) + static_cast<size_t>(array_->offset + i) * 16;
  }

  // Bytes of a string or binary view, range-checked.
  [[gnu::always_inline]] ArrowBufferView View(int64_t i) const {
    const auto* entry = ViewEntry(i);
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
}  // namespace quixote::detail::interop::foreign
