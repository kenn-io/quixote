// SPDX-License-Identifier: MIT
#pragma once
#include <bit>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <utility>
#include "quixote/error.h"

namespace quixote::detail::parquet_scan {
// Reads Thrift compact-protocol bytes in place, without building objects.
// It applies the decoding rules of the vendored TCompactProtocol, so both
// readers accept the same bytes. No value is returned that does not end
// before the end of the buffer.
//
// Most of a footer is short integers. The reader loads eight bytes at once
// and finds the end of an integer without a loop, so kPadding zero bytes
// must follow the end. A caller that reads many values keeps the reader in
// a local variable and calls only the members that are always inlined. The
// position then stays in a register.
class CompactReader {
 public:
  enum Type : uint8_t {
    Stop = 0, True = 1, False = 2, Byte = 3, I16 = 4, I32 = 5, I64 = 6, Double = 7,
    Binary = 8, List = 9, Set = 10, Map = 11, Struct = 12, Uuid = 13,
  };
  struct Elements { uint8_t type; uint32_t count; };
  static constexpr size_t kPadding = 8;

  CompactReader(const uint8_t* begin, const uint8_t* end) : p_(begin), end_(end) {}
  const uint8_t* position() const { return p_; }
  const uint8_t* end() const { return end_; }
  size_t remaining() const { return static_cast<size_t>(end_ - p_); }

  // Reads a field header. `id` holds the preceding field's ID, or zero at
  // the start of a struct. Returns Stop at the end of the struct.
  [[gnu::always_inline]] uint8_t Field(int16_t& id) {
    const auto byte = Octet();
    const uint8_t type = byte & 0x0f;
    if (type == Stop) return Stop;
    const auto delta = byte >> 4;
    id = delta ? static_cast<int16_t>(id + delta) : Int16();
    Check(type);
    return type;
  }
  // A Boolean field stores its value in the header; a list element uses one byte.
  bool ElementBool() { return Octet() == True; }
  int16_t Int16() { return static_cast<int16_t>(Int32()); }
  [[gnu::always_inline]] int32_t Int32() {
    const auto raw = static_cast<uint32_t>(Varint());
    return static_cast<int32_t>((raw >> 1) ^ (0u - (raw & 1)));
  }
  [[gnu::always_inline]] int64_t Int64() {
    const auto raw = Varint();
    return static_cast<int64_t>((raw >> 1) ^ (0ull - (raw & 1)));
  }
  [[gnu::always_inline]] std::string_view Bytes() {
    const auto size = static_cast<int32_t>(Varint());
    if (size < 0) Fail("negative length in Parquet metadata");
    if (static_cast<size_t>(size) > remaining()) Fail("Parquet metadata ends inside a value");
    const std::string_view value(reinterpret_cast<const char*>(p_), static_cast<size_t>(size));
    p_ += size;
    return value;
  }
  [[gnu::always_inline]] Elements Sequence() {
    const auto header = Octet();
    int32_t count = header >> 4;
    if (count == 15) count = static_cast<int32_t>(Varint());
    if (count < 0) Fail("negative length in Parquet metadata");
    const uint8_t type = header & 0x0f;
    Check(type);
    // Every element occupies at least one byte.
    if (static_cast<size_t>(count) > remaining()) Fail("Parquet metadata ends inside a list");
    return {type, static_cast<uint32_t>(count)};
  }
  // Passes over an integer of any width.
  [[gnu::always_inline]] void SkipInteger() {
    const auto stop = ~Load() & kContinues;
    if (!stop) [[unlikely]] LongVarint();
    else Advance((std::countr_zero(stop) >> 3) + 1);
  }
  // Passes over the value of a struct field.
  [[gnu::always_inline]] void SkipField(uint8_t type) {
    if (type >= I16 && type <= I64) SkipInteger();
    else if (type != True && type != False) SkipNested(type, 0);
  }

  // Passes over one value. `in_struct` is true for a struct field, whose
  // Boolean value lies in its header.
  void Skip(uint8_t type, bool in_struct, int depth = 0) {
    if (depth > kMaxDepth) Fail("Parquet metadata is nested too deeply");
    switch (type) {
      case True: case False:
        if (!in_struct) Octet();
        return;
      case Byte: Octet(); return;
      case I16: case I32: case I64: SkipInteger(); return;
      case Double: Advance(8); return;
      case Binary: Bytes(); return;
      case Uuid: Advance(16); return;
      case List: case Set: {
        const auto elements = Sequence();
        for (uint32_t i = 0; i < elements.count; ++i) Skip(elements.type, false, depth + 1);
        return;
      }
      case Map: {
        const auto count = static_cast<int32_t>(Varint());
        if (count < 0) Fail("negative length in Parquet metadata");
        if (!count) return;
        const auto types = Octet();
        const uint8_t key = types >> 4, value = types & 0x0f;
        Check(key);
        Check(value);
        if (static_cast<size_t>(count) > remaining()) Fail("Parquet metadata ends inside a map");
        for (int32_t i = 0; i < count; ++i) {
          Skip(key, false, depth + 1);
          Skip(value, false, depth + 1);
        }
        return;
      }
      case Struct: SkipStruct(depth); return;
      default: Fail("invalid type in Parquet metadata");
    }
  }

  // Integers and strings make up most structs. Only other types need a call.
  [[gnu::always_inline]] void SkipStruct(int depth = 0) {
    int16_t id = 0;
    for (auto type = Field(id); type != Stop; type = Field(id)) {
      if (type >= I16 && type <= I64) SkipInteger();
      else if (type == Binary) Bytes();
      else if (type != True && type != False) SkipNested(type, depth + 1);
    }
  }
  // Passes over a list whose elements the schema declares as structs. Like
  // the generated readers, it does not consult the element type on the wire.
  [[gnu::always_inline]] void SkipStructs() {
    const auto elements = Sequence();
    for (uint32_t i = 0; i < elements.count; ++i) SkipStruct();
  }

  static constexpr int kMaxDepth = 64;
  [[noreturn, gnu::noinline]] static void Fail(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

 private:
  static constexpr uint64_t kContinues = 0x8080808080808080;

  [[gnu::always_inline]] void SkipNested(uint8_t type, int depth) { *this = Skipped(*this, type, depth); }
  [[gnu::noinline]] static CompactReader Skipped(CompactReader in, uint8_t type, int depth) {
    in.Skip(type, true, depth);
    return in;
  }

  [[gnu::always_inline]] static void Check(uint8_t type) { if (type > Uuid) Fail("invalid type in Parquet metadata"); }
  [[gnu::always_inline]] uint8_t Octet() {
    if (p_ == end_) Fail("Parquet metadata ends inside a value");
    return *p_++;
  }
  [[gnu::always_inline]] void Advance(size_t bytes) {
    if (bytes > remaining()) Fail("Parquet metadata ends inside a value");
    p_ += bytes;
  }
  [[gnu::always_inline]] uint64_t Load() const {
    uint64_t word;
    std::memcpy(&word, p_, sizeof(word));
    if constexpr (std::endian::native == std::endian::big) word = __builtin_bswap64(word);
    return word;
  }
  [[gnu::always_inline]] uint64_t Varint() {
    auto word = Load();
    if (!(word & 0x80)) {
      Advance(1);
      return word & 0x7f;
    }
    const auto stop = ~word & kContinues;
    if (!stop) [[unlikely]] return LongVarint();
    Advance((std::countr_zero(stop) >> 3) + 1);
    // Keep the bits up to the last byte, then close the gaps between groups of seven.
    word &= stop ^ (stop - 1);
    word = (word & 0x007f007f007f007f) | (word & 0x7f007f007f007f00) >> 1;
    word = (word & 0x00003fff00003fff) | (word & 0x3fff00003fff0000) >> 2;
    return (word & 0x0fffffff) | (word & 0x0fffffff00000000) >> 4;
  }
  // An integer of more than eight bytes.
  [[gnu::always_inline]] uint64_t LongVarint() {
    const auto [value, in] = ReadLong(*this);
    *this = in;
    return value;
  }
  [[gnu::noinline]] static std::pair<uint64_t, CompactReader> ReadLong(CompactReader in) {
    uint64_t value = 0;
    for (int shift = 0; shift < 70; shift += 7) {
      const auto byte = in.Octet();
      value |= static_cast<uint64_t>(byte & 0x7f) << (shift < 64 ? shift : 63);
      if (!(byte & 0x80)) return {value, in};
    }
    Fail("variable-length integer in Parquet metadata is too long");
  }
  const uint8_t* p_;
  const uint8_t* end_;
};
}  // namespace quixote::detail::parquet_scan
