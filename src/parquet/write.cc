// SPDX-License-Identifier: MIT
#include "write.h"
#include "nested.h"
#include "dremel.h"
#include "block_codec.h"
#include "gzip_codec.h"
#include "integer.h"
#include "write_values.h"
#include "utf8.h"
#include "write_metadata.h"
#include "write_delta.h"
#include "pack_valid.h"
#include "pipeline.h"
#include "query.h"
#include "decimal.h"
#include "quixote/error.h"
#include "vendor/arrow/bit_util.h"
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <cmath>
#include <mutex>
#include <numeric>

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
namespace quixote::detail::parquet_write {
namespace {
inline void StoreFour(const std::byte* values, unsigned mask, std::byte* output) {
  if (mask == 15) {
    std::memcpy(output, values, 32);
  } else if (mask) {
    const uint8x16x2_t data{{vld1q_u8(reinterpret_cast<const uint8_t*>(values)),
                           vld1q_u8(reinterpret_cast<const uint8_t*>(values + 16))}};
    const auto* order = permutations.bytes[mask].data();
    vst1q_u8(reinterpret_cast<uint8_t*>(output), vqtbl2q_u8(data, vld1q_u8(order)));
    vst1q_u8(reinterpret_cast<uint8_t*>(output + 16), vqtbl2q_u8(data, vld1q_u8(order + 16)));
  }
}
}

std::size_t PackFourNative(const std::byte* values, const uint8_t* validity,
    std::size_t offset, std::size_t length, std::byte* output, uint8_t* levels,
    std::size_t level_offset) {
  return PackFour<StoreFour>(values, validity, offset, length, output, levels, level_offset);
}
SelectedValues SelectFourNative(const std::byte* values, const uint8_t* validity,
    std::size_t offset, std::size_t length, std::byte* output, std::size_t capacity) {
  return SelectValuesFour<StoreFour>(values, validity, offset, length, output, capacity);
}
}
#endif

namespace quixote::detail::parquet_write {
namespace {
// For pages of many megabytes, the tables of the highest levels would take up to 256 MiB for each thread. With at most
// four million entries they take 32, and such a page gets about a tenth larger. Pages up to 1 MiB need no more anyway.
ZSTD_compressionParameters ZstdParameters(int level, uint64_t page) {
  // Zstd takes a size of zero as unknown, and would prepare for the largest one.
  auto parameters = ZSTD_getCParams(level, std::max<uint64_t>(page, 1), 0);
  parameters.chainLog = std::min(parameters.chainLog, 22u);
  parameters.hashLog = std::min(parameters.hashLog, 22u);
  // From 2^27 on, Zstd adds a table of 64 MiB for matches that are far away.
  parameters.windowLog = std::min(parameters.windowLog, 26u);
  return parameters;
}

class Compressor {
 public:
  explicit Compressor(std::pmr::memory_resource* resource) : resource_(resource), table_(resource) {}
  Compressor(const Compressor&) = delete;
  Compressor& operator=(const Compressor&) = delete;
  ~Compressor() { ZSTD_freeCCtx(context_); }
  std::span<const std::byte> Encode(ParquetCompression codec, std::span<const std::byte> input, Bytes& output) {
    if (codec == ParquetCompression::Gzip) {
      parquet_gzip::Encode(input, table_, output);
      return output;
    }
    if (codec != ParquetCompression::Zstd) {
      parquet_block::Encode(codec, input, table_, output);
      return output;
    }
    if (!context_) context_ = ZSTD_createCCtx_advanced({Allocate, Free, this});
    // Zstd can go on after an allocation that failed. So a trial without enough memory does not end the write.
    if (error_) std::rethrow_exception(std::exchange(error_, nullptr));
    if (!context_) throw std::bad_alloc();
    const auto bound = ZSTD_compressBound(input.size());
    if (output.size() < bound) output.resize(bound);
    const auto set = ZSTD_CCtx_setCParams(context_, ZstdParameters(zstd_level, input.size()));
    if (ZSTD_isError(set)) throw EngineError(ErrorCode::Internal, ZSTD_getErrorName(set));
    const auto size = ZSTD_compress2(context_, output.data(), output.size(), input.data(), input.size());
    if (error_) std::rethrow_exception(std::exchange(error_, nullptr));
    if (ZSTD_isError(size)) throw EngineError(ErrorCode::Internal, ZSTD_getErrorName(size));
    return {output.data(), size};
  }
  int zstd_level = 1;
  // Gives back the memory that it keeps for the next page.
  void Release() {
    std::pmr::vector<uint32_t>(table_.get_allocator()).swap(table_);
    ZSTD_freeCCtx(std::exchange(context_, nullptr));
    error_ = nullptr;
  }
 private:
  struct alignas(std::max_align_t) Header { std::size_t size; };
  static void* Allocate(void* opaque, std::size_t size) noexcept {
    auto& self = *static_cast<Compressor*>(opaque);
    try {
      if (size > SIZE_MAX - sizeof(Header)) throw std::bad_alloc();
      auto* header = static_cast<Header*>(self.resource_->allocate(size + sizeof(Header), alignof(Header)));
      header->size = size;
      return header + 1;
    } catch (...) { if (!self.error_) self.error_ = std::current_exception(); return nullptr; }
  }
  static void Free(void* opaque, void* address) noexcept {
    if (!address) return;
    auto* header = static_cast<Header*>(address) - 1;
    static_cast<Compressor*>(opaque)->resource_->deallocate(header, header->size + sizeof(Header), alignof(Header));
  }
  std::pmr::memory_resource* resource_;
  std::pmr::vector<uint32_t> table_;
  ZSTD_CCtx* context_ = nullptr;
  std::exception_ptr error_;
};
void Varint(Bytes& bytes, uint32_t value) {
  while (value >= 128) { bytes.push_back(std::byte((value & 127) | 128)); value >>= 7; }
  bytes.push_back(std::byte(value));
}

// What the encoder needs of the options.
struct EncodingOptions {
  ParquetCompression compression;
  uint32_t row_group_rows, page_rows;
  int zstd_level;
};
// The rest, for the end of the file.
struct FooterOptions {
  std::vector<std::vector<int32_t>> field_ids;
  std::shared_ptr<ParquetFileInfo> info;
};
struct Slice { Batch batch; uint64_t begin, count; };
uint64_t CopyLevels(const uint8_t* validity, uint64_t index, uint64_t length,
                    uint8_t* levels, uint64_t row) {
  uint64_t count = 0;
  while (length) {
    if (row % 8 == 0 && length >= 64) {
      uint64_t mask = UINT64_MAX;
      if (validity) {
        std::memcpy(&mask, validity + index / 8, 8);
        if constexpr (std::endian::native == std::endian::big) mask = __builtin_bswap64(mask);
        const auto shift = index % 8;
        if (shift) mask = (mask >> shift) | (uint64_t(validity[index / 8 + 8]) << (64 - shift));
      }
      count += std::popcount(mask);
      auto stored = mask;
      if constexpr (std::endian::native == std::endian::big) stored = __builtin_bswap64(stored);
      std::memcpy(levels + row / 8, &stored, 8);
      index += 64; row += 64; length -= 64;
      continue;
    }
    const auto n = std::min<uint64_t>(length, 8 - row % 8);
    unsigned mask = (1U << n) - 1;
    if (validity) {
      unsigned bits = validity[index / 8] >> (index % 8);
      if (index % 8 + n > 8) bits |= unsigned(validity[index / 8 + 1]) << (8 - index % 8);
      mask &= bits;
    }
    levels[row / 8] |= mask << (row % 8);
    count += std::popcount(mask);
    index += n; row += n; length -= n;
  }
  return count;
}
void CheckDecimalPrecision(Int128 coefficient, Type type) {
  if (!FitsDecimal(coefficient, type))
    throw EngineError(ErrorCode::Invalid, "Parquet decimal value exceeds its precision");
}

struct PageCursor {
  std::span<const Slice> slices;
  std::size_t column, slice_index;
  uint64_t slice_offset, remaining;
  template<class Word, bool Decimal> void Read(std::span<std::byte> output) {
    while (!output.empty()) {
      if (!remaining || slice_index == slices.size())
        throw EngineError(ErrorCode::Internal, "Parquet selected values exhausted");
      const auto& slice = slices[slice_index];
      const auto& input = Columns(slice.batch)[column];
      const auto index = input.offset + slice.begin + slice_offset;
      auto length = std::min(remaining, slice.count - slice_offset);
      const auto source_width = Decimal ? (input.value_width ? input.value_width : 16) : sizeof(Word);
      const auto* values = input.values.data() + index * source_width;
      const auto* validity = input.validity.size() ? reinterpret_cast<const uint8_t*>(input.validity.data()) : nullptr;
      uint64_t count = 0;
      if (!validity && source_width == sizeof(Word)) {
        length = std::min(length, uint64_t(output.size() / sizeof(Word)));
        std::memcpy(output.data(), values, length * sizeof(Word));
        count = length;
      } else if constexpr (Decimal) {
        length = std::min(length, uint64_t(output.size() / sizeof(Word)));
        auto pack = [&]<class Source>() {
          for (uint64_t i = 0; i < length; ++i) {
            if (!validity || bits::GetBit(validity, index + i)) {
              Source source;
              std::memcpy(&source, values + i * sizeof(Source), sizeof(Source));
              const Int128 value = source;
              const auto word = static_cast<Word>(value);
              std::memcpy(output.data() + count * sizeof(Word), &word, sizeof(Word));
              ++count;
            }
          }
        };
        if (source_width == 4) pack.template operator()<int32_t>();
        else if (source_width == 8) pack.template operator()<int64_t>();
        else pack.template operator()<Int128>();
      } else if constexpr (sizeof(Word) == 8) {
        const auto selected = SelectValuesNative(values, validity, index, length,
            output.data(), output.size() / sizeof(Word));
        count = selected.values;
        length = selected.rows;
      } else {
        length = std::min(length, uint64_t(output.size() / sizeof(Word)));
        for (uint64_t i = 0; i < length; ++i) {
          if (!validity || bits::GetBit(validity, index + i)) {
            std::memcpy(output.data() + count * sizeof(Word), values + i * sizeof(Word), sizeof(Word));
            ++count;
          }
        }
      }
      output = output.subspan(count * sizeof(Word));
      remaining -= length; slice_offset += length;
      if (slice_offset == slice.count) { ++slice_index; slice_offset = 0; }
    }
  }
};
// A missing group or an empty repeated field still contributes one level
// pair to every descendant leaf. Only a fully defined scalar has value bytes.
template<class Emit>
void Shred(const Field& field, const Column& column, uint64_t row, std::span<const size_t> path,
           int def, int rep_depth, int rep, Emit& emit) {
  const auto pos = column.offset + row;
  if (column.validity.size() && !bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), pos)) {
    if (!field.nullable) throw EngineError(ErrorCode::Invalid, "null required Parquet field");
    emit(def, rep, nullptr, 0);
    return;
  }
  def += field.nullable;
  if (path.empty()) { emit(def, rep, &column, row); return; }
  const auto child = path.front();
  const auto& next = field.type.fields()[child];
  const auto& values = column.children->columns[child];
  if (field.type.has_list_offsets()) {
    const auto first = StringOffset(column, pos), end = StringOffset(column, pos + 1);
    if (first == end) emit(def, rep, nullptr, 0);
    for (auto i = first; i < end; ++i)
      Shred(next, values, i, path.subspan(1), def + 1, rep_depth + 1,
            i == first ? rep : rep_depth + 1, emit);
  } else Shred(next, values, pos, path.subspan(1), def, rep_depth, rep, emit);
}

// Levels are not compressed. So equal ones become a run if that saves more than its five bytes and the header of what
// follows it, or if there is nothing else.
constexpr size_t kLeastRunBits = 64;

// The lowest `bits` bits of every `space` bits.
constexpr uint64_t Blocks(unsigned bits, unsigned space) {
  uint64_t mask = 0;
  for (unsigned at = 0; at < 64; at += space) mask |= (bits < 64 ? (uint64_t{1} << bits) - 1 : UINT64_MAX) << at;
  return mask;
}

void EncodeLevels(Bytes& out, std::span<const uint8_t> values, unsigned maximum) {
  if (!maximum) return;
  const unsigned width = std::bit_width(maximum);
  const auto ones = Blocks(width, 16), twos = Blocks(2 * width, 32), fours = Blocks(4 * width, 64);
  size_t begin = 0;  // Of the values that are not written yet.
  const auto pack = [&](size_t end) {
    if (begin == end) return;
    const auto groups = (end - begin + 7) / 8;
    Varint(out, groups * 2 + 1);
    auto at = out.size();
    out.resize(at + groups * width);
    for (; begin < end; begin += 8) {
      // Eight levels, one in each byte. Three times, every second part moves next to the one before it, until no bits
      // are between them.
      uint64_t word = 0;
      std::memcpy(&word, values.data() + begin, std::min<size_t>(end - begin, 8));
      if constexpr (std::endian::native == std::endian::big) word = __builtin_bswap64(word);
      word = (word & ones) | (word >> (8 - width) & ones << width);
      word = (word & twos) | (word >> (16 - 2 * width) & twos << 2 * width);
      word = (word & fours) | (word >> (32 - 4 * width) & fours << 4 * width);
      for (unsigned i = 0; i < width; ++i) out[at++] = std::byte(word >> (8 * i));
    }
  };
  for (size_t i = 0, end; i < values.size(); i = end) {
    for (end = i + 1; end < values.size() && values[end] == values[i];) ++end;
    // Packed values come in groups of eight, so the first ones of the run can belong to those before it.
    const auto from = begin + (i - begin + 7) / 8 * 8;
    if (end > from && ((end - from) * width >= kLeastRunBits || (!i && end == values.size()))) {
      pack(from);
      Varint(out, (end - from) * 2);
      out.push_back(std::byte(values[i]));
      begin = end;
    }
  }
  pack(values.size());
}

// The same for levels of one bit, which are packed already. Looks at 64 of them at a time, so it finds runs that fill one
// of these words.
void AppendBitRuns(Bytes& out, std::span<const std::byte> bits, size_t count) {
  const auto at = [&](size_t i) {
    // The bits behind the last level are zero. They must not end a run of ones.
    const auto rest = 8 * (i + 1) > count ? count % 8 : 0;
    return rest && bits[i] == std::byte((1u << rest) - 1) ? std::byte{0xff} : bits[i];
  };
  const auto word = [&](size_t i) {
    uint64_t levels;
    std::memcpy(&levels, bits.data() + i, 8);
    return levels;
  };
  size_t begin = 0;
  const auto pack = [&](size_t end) {
    if (begin == end) return;
    Varint(out, (end - begin) * 2 + 1);
    out.insert(out.end(), bits.begin() + begin, bits.begin() + end);
  };
  const auto run = [&](size_t from, size_t end) {
    pack(from);
    Varint(out, (std::min(end * 8, count) - from * 8) * 2);
    out.push_back(bits[from] & std::byte{1});
    begin = end;
  };
  for (size_t i = 0; i + 8 <= bits.size();) {
    const auto levels = word(i);
    if (levels && ~levels) { i += 8; continue; }
    auto from = i, end = i + 8;
    while (from > begin && bits[from - 1] == bits[i]) --from;
    while (end + 8 <= bits.size() && word(end) == levels) end += 8;
    while (end < bits.size() && at(end) == bits[i]) ++end;
    run(from, end);
    i = end;
  }
  // The last word can be cut off. A run is still shorter if there is nothing else.
  if (!begin && bits.size() <= 16 && (at(0) == std::byte{0} || at(0) == std::byte{0xff})) {
    size_t end = 1;
    while (end < bits.size() && at(end) == at(0)) ++end;
    if (end == bits.size()) run(0, end);
  }
  pack(bits.size());
}
class ColumnEncoder {
 public:
  using allocator_type = std::pmr::polymorphic_allocator<std::byte>;
  explicit ColumnEncoder(allocator_type allocator)
      : chunk(allocator.resource()), pages(allocator.resource()), bounds(allocator.resource()), chunk_bound_bytes(allocator.resource()), lower_(allocator.resource()), upper_(allocator.resource()), raw_(allocator), levels_(allocator), runs_(allocator), encoded_(allocator),
        compressor_(allocator.resource()) {}
  void Start(std::size_t index) {
    chunk_size = 0;
    dictionary_bytes = 0;
    pages.clear();
    bounds.clear();
    column_index_usable = true;
    low_bytes_.reset();
    high_bytes_.reset();
    chunk_bounds = {};
    chunk_bound_bytes.clear();
    level_count = null_count = nan_count = 0;
    byte_array_data_bytes = 0;
    column_index = index; ready = false; uncompressed = 0; encodings = 0;
    column_rows_ = slice_index_ = slice_offset_ = 0;
    use_deltas_.reset();
  }
  bool Encode(std::span<const Slice> slices, uint64_t rows, const Schema& schema, const ParquetLeaf& leaf, const EncodingOptions& options) {
    source_index_ = leaf.root;
    compressor_.zstd_level = options.zstd_level;
    if (pages.empty()) pages.reserve((rows - 1) / options.page_rows + 1);
    pages.push_back({static_cast<int64_t>(column_rows_)});
    lower_.clear();
    upper_.clear();
    if (!leaf.children.empty()) return EncodeNested(slices, rows, schema.fields[source_index_], leaf, options);
    const auto type = schema.fields[source_index_].type;
    if (type == Type::Boolean)
      return EncodeBooleans(slices, rows, schema.fields[source_index_].nullable, options);
    if ((type.integer_bits() && type != Type::Int64) || type.is_floating() || type.has_byte_offsets() || type == Type::Date64() || type.id() == TypeId::Timestamp)
      return EncodeDictionaryOrDelta(slices, rows, schema.fields[source_index_], options);
    if (type.id() == TypeId::Decimal128) {
      if (type.precision() <= 9) return EncodeValues<uint32_t, true>(slices, rows, schema, options);
      if (type.precision() <= 18) return EncodeValues<uint64_t, true>(slices, rows, schema, options);
      return EncodeValues<UInt128, true>(slices, rows, schema, options);
    }
    return type == Type::Date32 ? EncodeValues<uint32_t>(slices, rows, schema, options)
                                : EncodeValues<uint64_t>(slices, rows, schema, options);
  }
  template <class Word, bool Decimal = false>
  bool EncodeValues(std::span<const Slice> slices, uint64_t rows, const Schema& schema, const EncodingOptions& options) {
    const auto count = std::min<uint64_t>(options.page_rows, rows - column_rows_);
    const auto& field = schema.fields[source_index_];
    // This path can encode directly from borrowed native words or a delta cursor.
    // Reduce each source slice without materializing a second values buffer.
    Int128 low = 0, high = 0;
    bool any = false;
    uint64_t left = count, begin = slice_offset_;
    for (size_t i = slice_index_; left; ++i, begin = 0) {
      const auto& slice = slices[i];
      const auto& col = Columns(slice.batch)[source_index_];
      const auto at = col.offset + slice.begin + begin;
      const auto n = std::min(left, slice.count - begin);
      auto reduce = [&]<class T>() {
        const auto* values = col.values.data() + at * sizeof(T);
        // Reduce dense slices in their native width. Compact decimal input
        // can have a different width from the next slice of the same page.
        const auto* valid = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
        uint64_t first = 0;
        if (valid) while (first < n && !bits::GetBit(valid, at + first)) ++first;
        if (first == n) return;
        T minimum;
        std::memcpy(&minimum, values + first * sizeof(T), sizeof(T));
        T maximum = minimum;
        for (uint64_t j = first + 1; j < n; ++j) {
          if (valid && !bits::GetBit(valid, at + j)) continue;
          T x;
          std::memcpy(&x, values + j * sizeof(T), sizeof(x));
          minimum = std::min(minimum, x);
          maximum = std::max(maximum, x);
        }
        if (!any || minimum < low) low = minimum;
        if (!any || maximum > high) high = maximum;
        any = true;
      };
      const auto width = Decimal ? (col.value_width ? col.value_width : 16) : sizeof(Word);
      if (width == 4) reduce.template operator()<int32_t>();
      else if (width == 8) reduce.template operator()<int64_t>();
      else reduce.template operator()<Int128>();
      left -= n;
    }
    if (any) {
      if constexpr (Decimal) {
        CheckDecimalPrecision(low, field.type);
        CheckDecimalPrecision(high, field.type);
      }
      IntegerBound(lower_, low, sizeof(Word));
      IntegerBound(upper_, high, sizeof(Word));
    }
    const bool nullable = field.nullable;
    const auto level_prefix = StartLevels(count, nullable);
    uint64_t row = 0, valid_rows = 0;
    std::span<const std::byte> input;
    ValueEncoding encoding = Plain;
    bool selected = false;
    if constexpr (sizeof(Word) <= 8) {
      if (nullable || Decimal) {
        auto next_slice = slice_index_;
        auto next_offset = slice_offset_;
        auto* levels = nullable ? reinterpret_cast<uint8_t*>(levels_.data()) + level_prefix : nullptr;
        while (row < count) {
          const auto& slice = slices[next_slice];
          const auto& column = Columns(slice.batch)[source_index_];
          const auto index = column.offset + slice.begin + next_offset;
          const auto length = std::min(count - row, slice.count - next_offset);
          valid_rows += nullable ? CopyLevels(column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr,
                                               index, length, levels, row) : length;
          row += length; next_offset += length;
          if (next_offset == slice.count) { ++next_slice; next_offset = 0; }
        }
        PageCursor cursor{slices, source_index_, slice_index_, slice_offset_, count};
        auto read = +[](void* opaque, std::span<std::byte> output) {
          static_cast<PageCursor*>(opaque)->Read<Word, Decimal>(output);
        };
        if (TryEncodeDelta(valid_rows, sizeof(Word) * 8, &cursor, read, encoded_)) {
          encoding = Delta;
        } else {
          // A rejected trial may have consumed a prefix; replay only for PLAIN.
          cursor = {slices, source_index_, slice_index_, slice_offset_, count};
          raw_.resize(valid_rows * sizeof(Word));
          cursor.Read<Word, Decimal>(raw_);
          input = raw_;
        }
        slice_index_ = next_slice; slice_offset_ = next_offset;
        selected = true;
      }
    }
    if constexpr (sizeof(Word) <= 8 && std::endian::native == std::endian::little) {
      if (!selected && !nullable) {
      const auto& slice = slices[slice_index_];
      if (count <= slice.count - slice_offset_) {
        const auto& column = Columns(slice.batch)[source_index_];
        const auto index = column.offset + slice.begin + slice_offset_;
        // The row group's batch leases remain live through chunk publication.
        input = {column.values.data() + index * sizeof(Word), count * sizeof(Word)};
        row = valid_rows = count;
        slice_offset_ += count;
        if (slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
      }
      }
    }
    const bool borrowed = !input.empty();
    if (!borrowed && !selected) raw_.resize(count * sizeof(Word));
    while (row < count) {
      const auto& slice = slices[slice_index_];
      const auto& column = Columns(slice.batch)[source_index_];
      const auto index = column.offset + slice.begin + slice_offset_;
      const auto length = std::min(count - row, slice.count - slice_offset_);
      const auto* values = column.values.data() + index * sizeof(Word);
      if (!nullable) {
        std::memcpy(raw_.data() + valid_rows * sizeof(Word), values, length * sizeof(Word));
        valid_rows += length;
      } else {
        const auto* validity = reinterpret_cast<const uint8_t*>(column.validity.data());
        auto* levels = reinterpret_cast<uint8_t*>(levels_.data()) + level_prefix;
        if constexpr (sizeof(Word) == 8) {
          valid_rows += PackNative(values, column.validity.size() ? validity : nullptr,
              index, length, raw_.data() + valid_rows * sizeof(Word), levels, row);
        } else {
          for (uint64_t i = 0; i < length; ++i) {
            if (!column.validity.size() || bits::GetBit(validity, index + i)) {
              bits::SetBitTo(levels, row + i, true);
              std::memcpy(raw_.data() + valid_rows * sizeof(Word), values + i * sizeof(Word), sizeof(Word));
              ++valid_rows;
            }
          }
        }
      }
      row += length; slice_offset_ += length;
      if (slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
    }
    if (!borrowed && !selected) {
      raw_.resize(valid_rows * sizeof(Word));
      input = raw_;
    }
    if constexpr (sizeof(Word) <= 8) {
      if (!selected && TryEncodeDelta(input, sizeof(Word) * 8, encoded_) &&
          (options.compression != ParquetCompression::Zstd || borrowed ||
           ZSTD_compressBound(encoded_.size()) <= raw_.capacity()))
        encoding = Delta;
    }
    // Decimal FIXED bytes are big-endian; Parquet integer words are little-endian.
    if constexpr ((sizeof(Word) == 16) == (std::endian::native == std::endian::little)) {
      for (uint64_t i = 0; encoding == Plain && i < valid_rows; ++i) {
        auto* value = raw_.data() + i * sizeof(Word);
        std::reverse(value, value + sizeof(Word));
      }
    }
    std::span<const std::byte> values = encoding == Delta ? std::span<const std::byte>(encoded_) : input;
    return FinishPage(rows, count, valid_rows, encoding, values, options.compression,
                      encoding == Delta ? raw_ : encoded_);
  }
  std::optional<std::size_t> column_index;
  std::size_t group_slot = 0;
  bool ready = false;
  int64_t uncompressed = 0, dictionary_bytes = 0;
  uint8_t encodings = 0;
  // Keep small pages together. Large columns move to I/O in segments so
  // growing the chunk never has to copy the whole column or hold it twice.
  std::pmr::vector<ByteBuffer> chunk;
  size_t chunk_size = 0;
  ByteBuffer& StartPage(size_t payload) {
    constexpr size_t segment_size = 64 * 1024;
    if (chunk.empty() || chunk.back().size() >= segment_size || payload >= segment_size) {
      auto& part = chunk.emplace_back(chunk.get_allocator().resource());
      // Leave room for the compact page header before appending the payload.
      if (payload >= segment_size) part.Reserve(payload + 64);
    }
    return chunk.back();
  }
  std::pmr::vector<PageSummary> pages;
  std::pmr::string bounds;
  bool column_index_usable = true;
  // The bounds of the whole chunk for the footer, set by FinishBounds.
  ChunkBounds chunk_bounds;
  std::pmr::string chunk_bound_bytes;
  void FinishBounds(Type type) {
    if (low_bytes_) {
      chunk_bounds = AppendByteBounds(chunk_bound_bytes, type, *low_bytes_, *high_bytes_);
    } else if (!type.has_byte_offsets()) {
      std::optional<std::string_view> low, high;
      for (const auto& page : pages) {
        // Pages of only nulls or only NaNs have no bounds.
        if (!page.lower_size) continue;
        const auto lo = page.Lower(bounds), hi = page.Upper(bounds);
        if (!low || CompareBounds(type, lo, *low) < 0) low = lo;
        if (!high || CompareBounds(type, hi, *high) > 0) high = hi;
      }
      if (!low) return;
      chunk_bounds = {0, uint16_t(low->size()), uint16_t(high->size()), true, true, true, true};
      chunk_bound_bytes.append(*low).append(*high);
    }
  }
  int64_t null_count = 0, nan_count = 0;
  int64_t byte_array_data_bytes = 0;

 private:
  std::pmr::string lower_, upper_;
  // The smallest and largest text or binary value so far, in the row group's slices.
  std::optional<std::string_view> low_bytes_, high_bytes_;
  static void IntegerBound(std::pmr::string& result, Int128 x, size_t width) {
    result.resize(width);
    for (size_t i = 0; i < width; ++i)
      result[width == 16 ? width - i - 1 : i] = char(static_cast<UInt128>(x) >> (8 * i));
  }
  size_t StartLevels(size_t count, bool nullable) {
    levels_.clear();
    if (nullable) {
      const auto groups = (count + 7) / 8;
      Varint(levels_, (groups << 1) | 1);
      const auto prefix = levels_.size();
      levels_.resize(prefix + groups, std::byte{0});
    }
    return nullable ? levels_.size() - (count + 7) / 8 : 0;
  }

  bool EncodeBooleans(std::span<const Slice> slices, uint64_t rows, bool nullable,
                      const EncodingOptions& options) {
    const auto count = std::min<uint64_t>(options.page_rows, rows - column_rows_);
    const auto prefix = StartLevels(count, nullable);
    raw_.assign((count + 7) / 8, std::byte{0});
    auto* packed = reinterpret_cast<uint8_t*>(raw_.data());
    uint64_t row = 0, present = 0;
    while (row < count) {
      const auto& slice = slices[slice_index_];
      const auto& column = Columns(slice.batch)[source_index_];
      const auto index = column.offset + slice.begin + slice_offset_;
      const auto length = std::min(count - row, slice.count - slice_offset_);
      const auto* values = reinterpret_cast<const uint8_t*>(column.values.data());
      const auto* validity = reinterpret_cast<const uint8_t*>(column.validity.data());
      const auto n = nullable ? CopyLevels(column.validity.size() ? validity : nullptr,
          index, length, reinterpret_cast<uint8_t*>(levels_.data()) + prefix, row) : length;
      if (n == length) {
        CopyLevels(values, index, length, packed, present);
        present += length;
      } else if (n) {
        for (uint64_t i = 0; i < length; ++i)
          if (bits::GetBit(validity, index + i))
            bits::SetBitTo(packed, present++, bits::GetBit(values, index + i));
      }
      row += length;
      slice_offset_ += length;
      if (slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
    }
    UpdateBooleanBounds(present);
    raw_.resize((present + 7) / 8);
    return FinishPage(rows, count, present, Plain, raw_, options.compression, encoded_);
  }

  void UpdateBooleanBounds(size_t present) {
    if (!present) return;
    const auto ones = std::accumulate(raw_.begin(), raw_.end(), size_t{},
        [](size_t total, std::byte b) { return total + std::popcount(uint8_t(b)); });
    lower_.assign(1, ones == present);
    upper_.assign(1, ones != 0);
  }

  template <class Float>
  void PackFloats(std::span<const std::string_view> values) {
    if (values.size() > INT32_MAX / sizeof(Float))
      throw EngineError(ErrorCode::ResourceLimit, "Parquet page exceeds format limit");
    raw_.resize(values.size() * sizeof(Float));
    Float low = std::numeric_limits<Float>::infinity(), high = -low;
    for (size_t i = 0; i < values.size(); ++i) {
      Float x;
      std::memcpy(&x, values[i].data(), sizeof(Float));
      // Keep the original IEEE bits, including NaN payloads and signed zero.
      auto* dst = raw_.data() + i * sizeof(Float);
      std::memcpy(dst, values[i].data(), sizeof(Float));
      if constexpr (std::endian::native == std::endian::big) std::reverse(dst, dst + sizeof(Float));
      if (std::isnan(x)) { ++nan_count; continue; }
      low = std::min(low, x);
      high = std::max(high, x);
    }
    if (low <= high) {
      using Word = std::conditional_t<sizeof(Float) == 4, uint32_t, uint64_t>;
      IntegerBound(lower_, std::bit_cast<Word>(low == 0 ? -Float{0} : low), sizeof(Float));
      IntegerBound(upper_, std::bit_cast<Word>(high == 0 ? Float{0} : high), sizeof(Float));
    }
  }

  bool EncodeNested(std::span<const Slice> slices, uint64_t rows, const Field& root,
                    const ParquetLeaf& leaf, const EncodingOptions& options) {
    auto* resource = raw_.get_allocator().resource();
    std::pmr::vector<uint8_t> defs(resource), reps(resource);
    std::pmr::vector<std::string_view> values(resource);
    const auto& type = leaf.type;
    const int decimal_width = type.precision() <= 9 ? 4 : type.precision() <= 18 ? 8 : 16;
    Int128 low = 0, high = 0;
    size_t present = 0;
    raw_.clear();
    auto emit = [&](int def, int rep, const Column* col, uint64_t row) {
      if (defs.size() >= INT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "too many Parquet page levels");
      defs.push_back(def);
      reps.push_back(rep);
      if (!col) return;
      if (type == Type::Boolean) {
        if (!(present % 8)) raw_.push_back(std::byte{});
        if (CellAt(type, *col, row).number) raw_.back() |= std::byte(1u << (present % 8));
      } else if (type.id() == TypeId::Decimal128) {
        const auto coefficient = CellAt(type, *col, row).number;
        CheckDecimalPrecision(coefficient, type);
        if (!present || coefficient < low) low = coefficient;
        if (!present || coefficient > high) high = coefficient;
        const auto number = static_cast<UInt128>(coefficient);
        for (int j = 0; j < decimal_width; ++j) {
          const int byte = decimal_width == 16 ? 15 - j : j;
          raw_.push_back(std::byte(number >> (8 * byte)));
        }
      } else if (type.has_byte_offsets()) values.push_back(*StringAt(*col, row));
      else {
        const auto width = ValueBitWidth(type) / 8;
        values.emplace_back(reinterpret_cast<const char*>(col->values.data()) + (col->offset + row) * width, width);
      }
      ++present;
    };
    const auto count = std::min<uint64_t>(options.page_rows, rows - column_rows_);
    for (uint64_t i = 0; i < count; ++i) {
      const auto& slice = slices[slice_index_];
      Shred(root, Columns(slice.batch)[leaf.root], slice.begin + slice_offset_, leaf.children, 0, 0, 0, emit);
      if (++slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
    }
    levels_.clear();
    EncodeLevels(levels_, reps, leaf.repetition);
    const auto rep_bytes = levels_.size();
    EncodeLevels(levels_, defs, leaf.definition);
    auto encoding = Plain;
    if (type == Type::Boolean) {
      UpdateBooleanBounds(present);
    } else if (type.id() == TypeId::Decimal128) {
      if (present) {
        IntegerBound(lower_, low, decimal_width);
        IntegerBound(upper_, high, decimal_width);
      }
    } else {
      encoding = EncodeDictionaryPage(type, values, options);
    }
    if (defs.size() > static_cast<uint64_t>(INT64_MAX - level_count))
      throw EngineError(ErrorCode::ResourceLimit, "Parquet leaf count exceeds format limit");
    level_count += defs.size();
    return FinishPage(rows, defs.size(), present, encoding, raw_, options.compression, encoded_,
                      0, rep_bytes, count);
  }
  bool EncodeDictionaryOrDelta(std::span<const Slice> slices, uint64_t rows, const Field& field,
                               const EncodingOptions& options) {
    const auto count = std::min<uint64_t>(options.page_rows, rows - column_rows_);
    const bool nullable = field.nullable;
    const auto level_prefix = StartLevels(count, nullable);
    std::pmr::vector<std::string_view> values(raw_.get_allocator().resource());
    const bool strings = field.type.has_byte_offsets();
    const size_t width = strings ? 0 : ValueBitWidth(field.type) / 8;
    size_t row = 0;
    while (row < count) {
      const auto& slice = slices[slice_index_];
      const auto& column = Columns(slice.batch)[source_index_];
      const auto index = column.offset + slice.begin + slice_offset_;
      const auto length = std::min(count - row, slice.count - slice_offset_);
      const auto* valid = column.validity.size() ?
          reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
      const auto present = nullable ? CopyLevels(valid, index, length,
          reinterpret_cast<uint8_t*>(levels_.data()) + level_prefix, row) : length;
      if (length == count) values.reserve(present);
      if (present) {
        const auto* data = reinterpret_cast<const char*>(column.values.data());
        const auto* offsets = strings ? column.offsets.data() : nullptr;
        for (size_t i = 0; i < length; ++i) {
          if (present != length && !bits::GetBit(valid, index + i)) continue;
          if (strings) {
            const auto start = StringOffset(offsets, index + i, column.offset_width);
            const auto end = StringOffset(offsets, index + i + 1, column.offset_width);
            values.emplace_back(end == start ? "" : data + start, end - start);
          } else {
            values.emplace_back(data + (index + i) * width, width);
          }
        }
      }
      row += length;
      slice_offset_ += length;
      if (slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
    }
    const auto valid_rows = values.size();
    auto encoding = EncodeDictionaryPage(field.type, values, options);
    return FinishPage(rows, count, valid_rows, encoding, raw_, options.compression, encoded_,
                      field.type.is_floating() && encoding == Plain ? ValueBitWidth(field.type) / 8 : 0);
  }

  ValueEncoding EncodeDictionaryPage(Type type, std::span<const std::string_view> values,
                                     const EncodingOptions& options) {
    if (type == Type::Float32) PackFloats<float>(values);
    else if (type == Type::Float64) PackFloats<double>(values);
    else if (!values.empty() && type.has_byte_offsets()) {
      const auto [lo, hi] = std::ranges::minmax_element(values);
      if (!low_bytes_ || *lo < *low_bytes_) low_bytes_ = *lo;
      if (!high_bytes_ || *hi > *high_bytes_) high_bytes_ = *hi;
      // The index has no way to leave out the upper bound of a single page.
      const auto cut = AppendByteBounds(lower_, type, *lo, *hi);
      column_index_usable &= cut.has_upper;
      upper_.assign(cut.Upper(lower_));
      lower_.resize(cut.lower_size);
    } else if (!values.empty()) {
      const auto [low, high] = PackIntegers(type, values, raw_);
      const size_t width = raw_.size() / values.size();
      IntegerBound(lower_, low, width);
      IntegerBound(upper_, high, width);
    }
    Bytes dictionary(raw_.get_allocator().resource());
    auto encoding = EncodePageValues(type, values, !column_rows_, dictionary_, dictionary, raw_,
                                     byte_array_data_bytes);
    if (!dictionary.empty()) {
      std::span<const std::byte> payload = dictionary;
      if (options.compression != ParquetCompression::Uncompressed)
        payload = compressor_.Encode(options.compression, dictionary, encoded_);
      if (payload.size() > INT32_MAX)
        throw EngineError(ErrorCode::ResourceLimit, "encoded Parquet dictionary exceeds format limit");
      auto& part = StartPage(payload.size());
      AppendDictionaryHeader(part, dictionary_->size(), dictionary.size(), payload.size());
      uncompressed += part.size() + dictionary.size();
      part.Append(payload);
      dictionary_bytes = chunk_size = part.size();
      encodings |= Plain;
    }
    // For Int32 and Date64, deltas have been tried already.
    if (encoding == Plain && !type.is_floating() && !type.has_byte_offsets() && type != Type::Int32 && type != Type::Date64() &&
        TryDeltas(values.size(), options.compression))
      encoding = Delta;
    return encoding;
  }

  size_t CompressedSize(std::span<const std::byte> page, ParquetCompression compression, Bytes& output) {
    return std::min(page.size(), compressor_.Encode(compression, page, output).size());
  }

  // Turns a page of plain integers into deltas if that saves at least a sixteenth. Less is not worth the time to write
  // and read them. A codec can do better with the plain values, above all if they repeat, so the sizes are compared
  // after compression. That takes time, so it is not done for every page. The first page decides, and a later one only
  // if it looks different: if deltas save less of it, or if a few of its plain values compress better. Pages with few
  // values stay plain.
  bool TryDeltas(size_t count, ParquetCompression compression) {
    // The page is little-endian, and the encoder reads native words.
    if (std::endian::native != std::endian::little || count < 128 || !use_deltas_.value_or(true)) return false;
    const auto worth = [](size_t deltas, size_t plain) { return deltas < plain - plain / 16; };
    bool use = false;
    try {
      // The comparison must not make the write fail, also not after it has succeeded. How large a buffer gets that has to
      // grow depends on what it held before, and on the standard library. So the comparison has its own ones, which are
      // gone before the page needs memory, and those of the page grow as if nothing had been compared.
      Bytes deltas(raw_.get_allocator()), trial(raw_.get_allocator());
      use = TryEncodeDelta(raw_, 8 * raw_.size() / count, deltas) && worth(deltas.size(), raw_.size());
      if (use && compression != ParquetCompression::Uncompressed) {
        const auto share = double(deltas.size()) / raw_.size();
        const auto few = std::min<size_t>(raw_.size(), 4096);
        trial.reserve(few + few / 4);  // Enough for each codec.
        const auto sample = double(CompressedSize(std::span(raw_).subspan((raw_.size() - few) / 2 / 8 * 8, few), compression, trial)) / few;
        if (!use_deltas_ || share > 1.1 * delta_share_ || sample < 0.9 * plain_sample_) {
          const auto coded = CompressedSize(deltas, compression, trial);
          Bytes(trial.get_allocator()).swap(trial);
          use = worth(coded, CompressedSize(raw_, compression, encoded_));
          use_deltas_ = use;
          delta_share_ = share;
          plain_sample_ = sample;
        }
      }
      // The buffer of the page keeps its capacity for the columns that follow.
      if (use) raw_.assign(deltas.begin(), deltas.end());
    } catch (const EngineError& error) {
      // An optional trial must fit the current query grant.
      if (error.code() != ErrorCode::ResourceLimit) throw;
      use = false;
      // What the codec keeps from a small sample is in the way of what it needs for the whole page now. But encoded_ stays,
      // also if it is from a larger column: a new one grows in steps, with the old one beside it, and can need more.
      compressor_.Release();
    }
    if (!use_deltas_) use_deltas_ = use;
    return use;
  }

  bool FinishPage(uint64_t rows, size_t count, size_t valid_rows, ValueEncoding encoding,
                  std::span<const std::byte> values, ParquetCompression compression, Bytes& scratch, size_t split_width = 0, size_t repetition_bytes = 0, uint32_t logical_rows = 0) {
    std::span<const std::byte> levels = levels_;
    if (!logical_rows && !levels.empty()) {  // A flat column, with one bit for each row.
      runs_.clear();
      AppendBitRuns(runs_, levels.last((count + 7) / 8), count);
      levels = runs_;
    }
    if (levels.size() > INT32_MAX || values.size() > size_t(INT32_MAX) - levels.size())
      throw EngineError(ErrorCode::ResourceLimit, "Parquet data page exceeds format size limit");
    const auto raw_values = values.size();
    bool compressed = false;
    if (compression != ParquetCompression::Uncompressed && !values.empty()) {
      // Delta consumed the native words. Reuse their owned buffer for compression.
      auto encoded = compressor_.Encode(compression, values, scratch);
      const auto plain = values;
      if (encoded.size() < values.size()) { values = encoded; compressed = true; }
      if (split_width) {
        // An optional trial must fit the current query grant. Keep the PLAIN
        // result available until we know which representation is smaller.
        auto* resource = scratch.get_allocator().resource();
        try {
          Bytes split(plain.size(), resource), trial(resource);
          for (size_t lane = 0; lane < split_width; ++lane)
            for (size_t i = 0; i < valid_rows; ++i)
              split[lane * valid_rows + i] = plain[i * split_width + lane];
          auto candidate = compressor_.Encode(compression, split, trial);
          if (candidate.size() < values.size()) {
            scratch.swap(trial);
            values = candidate;
            encoding = ByteStreamSplit;
            compressed = true;
          }
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
        }
      }
    }
    auto& part = StartPage(levels.size() + values.size());
    const auto before = part.size();
    AppendPageHeader(part, count, count - valid_rows, levels.size(), raw_values, values.size(), compressed, encoding,
                     repetition_bytes, logical_rows ? logical_rows : count);
    uncompressed += part.size() - before + levels.size() + raw_values;
    encodings |= encoding;
    part.Append(levels);
    part.Append(values);
    auto& page = pages.back();
    if (part.size() - before > INT32_MAX)
      throw EngineError(ErrorCode::ResourceLimit, "Parquet indexed page exceeds format limit");
    page.start = bounds.size();
    page.lower_size = lower_.size();
    page.upper_size = upper_.size();
    bounds.append(lower_).append(upper_);
    page.size = static_cast<int32_t>(part.size() - before);
    chunk_size += page.size;
    page.nulls = count - valid_rows;
    page.all_null = !valid_rows;
    null_count += page.nulls;
    column_rows_ += logical_rows ? logical_rows : count;
    // Retire borrowed keys outside the writer lock, before releasing the group.
    if (column_rows_ == rows) dictionary_.reset();
    return column_rows_ == rows;
  }
 public:
  int64_t level_count = 0;
 private:
  size_t source_index_ = 0;
  Bytes raw_, levels_, runs_, encoded_;
  Compressor compressor_;
  std::shared_ptr<WriteDictionary> dictionary_;
  uint64_t column_rows_ = 0, slice_offset_ = 0;
  std::size_t slice_index_ = 0;
  std::optional<bool> use_deltas_;
  double delta_share_ = 0, plain_sample_ = 0;  // Of the page that decided: what deltas took of it, and some plain values.
};

uint64_t EncoderAllowance(const Schema& schema, const EncodingOptions& options) {
  // Per-page dictionary nodes, value views, levels and length streams plus
  // the compressor workspace. Raw string bytes are counted from their spans.
  const auto bytes = uint64_t(options.page_rows) * 160 + (1u << 20);
  if (options.zstd_level == 1) return bytes;
  // A higher level needs a larger workspace, which grows with the pages. Those of texts and lists can have any size.
  const bool fixed = std::ranges::none_of(schema.fields, [](const Field& field) {
    return field.type.is_nested() || field.type.has_byte_offsets();
  });
  const auto page = fixed ? uint64_t(options.page_rows) * 16 : uint64_t{INT32_MAX};
  return bytes + ZSTD_estimateCCtxSize_usingCParams(ZstdParameters(options.zstd_level, page));
}

uint64_t FixedPayloadWidth(Type type) {
  // Encoded narrow integers can occupy four bytes per row in both pending groups.
  if (type.integer_bits() && type.integer_bits() < 32) return 4;
  return (ValueBitWidth(type) + 7) / 8;
}

// Extra contexts and codec buffers can outlive the first group. Admit them
// only if the grant covers the largest possible later group and the final
// footer, even when the first projected batch contains only short values.
uint64_t WriterWorkingBytes(const Schema& schema, const EncodingOptions& options,
                            const SinkProducerBound& input, size_t workers, uint64_t limit) {
  const uint64_t rows = std::min<uint64_t>(input.rows, options.row_group_rows);
  const uint64_t groups = input.rows ? (input.rows - 1) / options.row_group_rows + 1 : 0;
  const uint64_t pages = (rows + options.page_rows - 1) / options.page_rows;
  WorkingBound total(limit);
  total.Add(workers, EncoderAllowance(schema, options) + sizeof(ExecutionContext) + sizeof(ColumnEncoder));
  total.Add(input.variable_bytes, 32); // payload trials, retained min/max and footer copies
  total.Add(rows, 4 * sizeof(Slice));
  for (const auto& field : schema.fields) {
    if (field.type.is_nested()) return limit;
    const auto width = field.type.has_byte_offsets() ? field.type.offset_width() : FixedPayloadWidth(field.type);
    total.Add(rows, 24 * width + 4 * sizeof(Column)); // two groups and their borrowed batch descriptors
    total.Add(pages, 512);
    WorkingBound footer(limit);
    footer.Add(4, sizeof(ColumnSummary) + 256);
    footer.Add(4, field.name.size());
    total.Add(pages, 4 * sizeof(PageSummary) + 128);
    total.Add(groups, footer.bytes());
    total.Add(footer.bytes());
  }
  return total.bytes();
}

class Writer final : public QuerySink {
 public:
  Writer(std::shared_ptr<BudgetResource> resource, std::shared_ptr<BudgetState> budget, Schema schema,
         std::shared_ptr<WriteFile> file, EncodingOptions options, std::size_t preparations,
         std::shared_ptr<const FooterOptions> footer)
      : resource_(std::move(resource)), budget_(std::move(budget)), schema_(std::move(schema)), layout_(schema_),
        file_(std::move(file)), options_(options), footer_(std::move(footer)),
        groups_{Group(resource_.get()), Group(resource_.get())}, spent_(resource_.get()),
        group_rows_(resource_.get()), summaries_(resource_.get()), bounds_(resource_.get()),
        encoders_(EncoderCount(preparations), resource_.get()) {}

  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t index) override {
    if (cancelled_) return InvokeResult::Cancelled;
    std::unique_lock lock(mutex_);
    if (footer_ready_) return InvokeResult::Finished;
    if (preparing_footer_ || wait_for_chunk_) return InvokeResult::Waiting;
    if (index >= encoders_.size()) return InvokeResult::Finished;
    // Only sealed groups are visible to encoders. A slot is not recycled until
    // every encoded column, including its borrowed statistics, has moved to I/O.
    if (!eof_ && sealed_ < 2 && (!sealed_ || groups_[front_].overlap)) {
      auto& group = groups_[(front_ + sealed_) % 2];
      bool pulled = false, consumed = false;
      {
        std::lock_guard output_lock(output.mutex);
        const auto& batch = carry_ ? carry_ : output.batch;
        if (batch) {
          const auto begin = carry_ ? carry_offset_ : 0;
          const auto count = std::min<uint64_t>(options_.row_group_rows - group.rows, batch->num_rows() - begin);
          const auto bytes = output.producer_bound ? SliceBytes(*batch, begin, count) : 0;
          // Clearing the slot lets every producer context run. Price both the
          // waiting slice and future producer work before making that irreversible.
          if (!sealed_ || CanOverlap(output.producer_bound->working_bytes, group, bytes)) {
            if (!carry_) {
              carry_ = std::move(output.batch);
              output.batch.reset();
              if (auto* op = ProfileScope::Current()) op->Input(carry_->num_rows());
              pulled = true;
            }
            consumed = true;
            if (!group.rows) if (auto* op = ProfileScope::Current()) group.profile_start = op->owner.Now();
            if (count) group.slices.push_back({*carry_, begin, count});
            group.rows += count;
            group.bytes += std::min(bytes, budget_->limit - group.bytes);
            carry_offset_ = begin + count;
            if (carry_offset_ == carry_->num_rows()) { carry_.reset(); carry_offset_ = 0; }
          } else {
            groups_[front_].overlap = false;
          }
        } else eof_ = output.finished;
      }
      if (group.rows == options_.row_group_rows || (eof_ && group.rows)) {
        group.overlap = encoders_.size() > 1 && output.producer_bound &&
                        CanOverlap(output.producer_bound->working_bytes, group, 0);
        if (encoders_.size() == 1 && summaries_.size() + layout_.leaves.size() > summaries_.capacity())
          summaries_.reserve(std::max(2 * summaries_.size(), summaries_.size() + layout_.leaves.size()));
        ++sealed_;
        lock.unlock(); query.Wake(); return InvokeResult::Ready;
      }
      if (consumed || eof_) {
        const bool wake = pulled || eof_;
        lock.unlock();
        if (wake) query.Wake();
        return InvokeResult::Ready;
      }
    }
    if (eof_ && !sealed_) {
      preparing_footer_ = true;
      lock.unlock();
      if (index_bytes_ > INT64_MAX - offset_)
        throw EngineError(ErrorCode::ResourceLimit, "Parquet indexes exceed format limit");
      auto& footer = encoders_[0].StartPage(0);
      AppendFooter(footer, schema_, options_.compression, group_rows_, summaries_, bounds_, offset_, footer_->field_ids);
      encoders_[0].chunk_size = footer.size();
      if (footer_->info) Describe(footer.size());
      lock.lock(); footer_ready_ = true; lock.unlock();
      query.Wake(); return InvokeResult::Finished;
    }
    auto& encoder = encoders_[index];
    if (encoder.ready) return InvokeResult::Waiting;
    if (!encoder.column_index) {
      for (size_t i = 0; i < sealed_; ++i) {
        const auto slot = (front_ + i) % 2;
        auto& group = groups_[slot];
        if (group.claimed == layout_.leaves.size()) continue;
        if (!group.overlap && (i || index >= layout_.leaves.size())) continue;
        encoder.Start(group.claimed++);
        encoder.group_slot = slot;
        break;
      }
      if (!encoder.column_index) return InvokeResult::Waiting;
    }
    const auto& group = groups_[encoder.group_slot];
    lock.unlock();
    const auto& leaf = layout_.leaves[*encoder.column_index];
    if (!encoder.Encode(group.slices, group.rows, schema_, leaf, options_)) return InvokeResult::Ready;
    encoder.FinishBounds(leaf.type);
    lock.lock(); encoder.ready = true; lock.unlock();
    query.Wake(); return InvokeResult::Waiting;
  }
  InvokeResult Write(QueryState& query, std::size_t index) override {
    if (written_) return InvokeResult::Finished;
    std::shared_ptr<Chunk> chunk;
    {
      std::lock_guard lock(mutex_);
      if (footer_ready_) {
        chunk = TakeChunk(encoders_[0], true);
      } else if (sealed_) {
        auto found = std::find_if(encoders_.begin(), encoders_.end(), [&](const ColumnEncoder& encoder) {
          return encoder.ready && encoder.group_slot == front_ && encoder.column_index == next_write_;
        });
        if (found == encoders_.end()) return InvokeResult::Waiting;
        ColumnSummary summary{offset_, static_cast<int64_t>(found->chunk_size),
                                    found->uncompressed, found->encodings, found->dictionary_bytes, found->null_count,
                                    found->byte_array_data_bytes,
                                    {}, found->nan_count};
        summary.level_count = found->level_count;
        const auto type = layout_.leaves[next_write_].type;
        summary.bounds = found->chunk_bounds;
        summary.bounds.start = bounds_.size();
        bounds_.append(found->chunk_bound_bytes);
        chunk = TakeChunk(*found, false);
        AppendIndexes(chunk->indexes, type, found->pages, found->bounds, found->column_index_usable && !found->nan_count, summary);
        if (chunk->indexes.size() > uint64_t(INT64_MAX - index_bytes_))
          throw EngineError(ErrorCode::ResourceLimit, "Parquet indexes exceed format limit");
        index_bytes_ += chunk->indexes.size();
        // A grant too small for overlapping groups must also retire the
        // previous I/O buffers before starting another column.
        wait_for_chunk_ = encoders_.size() == 1 && budget_->limit < EncoderAllowance(schema_, options_);
        summaries_.push_back(std::move(summary)); found->column_index.reset(); found->ready = false;
        if (++next_write_ == layout_.leaves.size()) {
          auto& group = groups_[front_];
          if (auto* op = ProfileScope::Current()) {
            chunk->group_start = group.profile_start;
            chunk->group_rows = group.rows;
            op->Output(group.rows);
            ProfileSlot::Add(op->op.row_groups_total, 1);
          }
          group_rows_.push_back(group.rows);
          spent_.swap(group.slices);
          group.rows = group.bytes = group.claimed = next_write_ = 0;
          --sealed_;
          if (groups_[1 - front_].rows) front_ = 1 - front_;
        }
      } else return InvokeResult::Waiting;
    }
    // The next column can need the memory of these batches.
    std::erase_if(spent_, [&](const Slice& slice) { return !IsForeign(slice.batch, *query.budget()); });
    const bool last = chunk->final;
    auto write = [this, chunk = std::move(chunk), &query]() mutable {
      if (!started_) { file_->Write(std::as_bytes(std::span("PAR1", 4))); started_ = true; }
      if (chunk->final) spool_.CopyTo(*file_);
      else spool_.Append(chunk->indexes.view());
      file_->WriteMany(chunk->bytes);
      if (chunk->group_rows) if (auto* op = ProfileScope::Current())
        op->owner.Span("ParquetWrite.RowGroup", op->op.id, chunk->group_start, op->owner.Now(), 0, chunk->group_rows, 0);
      if (chunk->final) {
        if (cancelled_ || query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "Parquet write cancelled");
        file_->Finish();
        query.MarkPublished();
        written_ = true;
      }
      chunk.reset();
      {
        std::lock_guard lock(mutex_);
        wait_for_chunk_ = false;
      }
      query.Wake();
    };
    // A context can still be at work on rows that a LIMIT cut off. The file must not appear before that has ended.
    if (last) query.StartPublish(index, std::move(write));
    else query.StartIO(index, std::move(write));
    query.Wake();
    // The last reference to a batch of the application can call its release function, which can wait for whatever the
    // query still has to do. So it goes without the lock, and when the others can go on without this context.
    spent_.clear();
    return InvokeResult::Waiting;
  }
  void RequestCancel() noexcept override { cancelled_ = true; file_->RequestCancel(); }
 private:
  struct Chunk {
    uint64_t group_start = 0, group_rows = 0;
    std::pmr::vector<ByteBuffer> bytes;
    ByteBuffer indexes;
    bool final;
    Chunk(std::pmr::vector<ByteBuffer> value, bool last, std::pmr::memory_resource* resource)
        : bytes(std::move(value)), indexes(resource), final(last) {}
  };
  bool wait_for_chunk_ = false;
  IndexSpool spool_;
  int64_t index_bytes_ = 0;
  struct Group {
    uint64_t profile_start = 0;
    explicit Group(std::pmr::memory_resource* resource) : slices(resource) {}
    std::pmr::vector<Slice> slices;
    uint64_t rows = 0, bytes = 0;
    size_t claimed = 0;
    bool overlap = false;
  };
  size_t EncoderCount(size_t preparations) const {
    std::lock_guard lock(budget_->ledger->mutex);
    const auto remaining = budget_->reservation - budget_->used;
    const auto affordable = remaining / EncoderAllowance(schema_, options_);
    if (remaining / 3 >= budget_->used && affordable >= preparations) return preparations;
    // Columns in one group can still encode in parallel at an intermediate grant.
    return std::clamp<uint64_t>(affordable, 1, std::min(preparations, layout_.leaves.size()));
  }
  uint64_t SliceBytes(const Batch& batch, uint64_t begin, uint64_t count) const {
    if (!count) return 0;
    WorkingBound payload(budget_->limit);
    for (size_t i = 0; i < schema_.fields.size(); ++i) {
      const auto type = schema_.fields[i].type;
      if (type.is_nested()) {
        payload.Add(ColumnRangeBytes(type, Columns(batch)[i], begin, count));
      } else if (type.has_byte_offsets()) {
        const auto& column = Columns(batch)[i];
        const auto first = column.offset + begin;
        payload.Add(StringOffset(column, first + count) - StringOffset(column, first));
        payload.Add(count, sizeof(int32_t));
      } else {
        payload.Add(count, FixedPayloadWidth(type));
      }
    }
    return payload.bytes();
  }
  bool CanOverlap(uint64_t producer_bytes, const Group& group, uint64_t incoming) const {
    WorkingBound need(budget_->limit);
    need.Add(producer_bytes);
    // Include concurrent replacements of raw, compressed, dictionary and
    // completed chunks for both groups, plus the metadata and slice vectors.
    need.Add(group.bytes, 12);
    need.Add(incoming, 12);
    if (sealed_ && &group != &groups_[front_]) need.Add(groups_[front_].bytes, 12);
    need.Add(encoders_.size(), EncoderAllowance(schema_, options_));
    const uint64_t pages = (uint64_t(options_.row_group_rows) + options_.page_rows - 1) / options_.page_rows;
    need.Add(layout_.leaves.size(), pages * 512 + 4 * sizeof(ColumnSummary));
    need.Add(summaries_.size(), 2 * sizeof(ColumnSummary));
    need.Add(bounds_.size(), 2);
    need.Add(group_rows_.size() + 2, 2 * sizeof(int64_t));
    need.Add(group.slices.size() + 1, 2 * sizeof(Slice));
    std::lock_guard lock(budget_->ledger->mutex);
    return need.bytes() < budget_->reservation - budget_->used;
  }
  // Before the file is finished: whatever fails later could not take that back.
  void Describe(size_t footer_size) {
    auto& info = *footer_->info;
    for (const auto rows : group_rows_) info.rows += rows;
    info.bytes = uint64_t(offset_) + index_bytes_ + footer_size;
    info.footer_bytes = footer_size - 8;  // Its length and the magic number.
    info.columns = DescribeColumns(schema_, group_rows_, summaries_, bounds_, footer_->field_ids);
  }
  std::shared_ptr<Chunk> TakeChunk(ColumnEncoder& encoder, bool final) {
    if (index_bytes_ > INT64_MAX - offset_ || encoder.chunk_size > uint64_t(INT64_MAX - offset_ - index_bytes_))
      throw EngineError(ErrorCode::ResourceLimit, "Parquet file exceeds format size limit");
    offset_ += encoder.chunk_size;
    return std::allocate_shared<Chunk>(ResourceAllocator<Chunk>(resource_), std::move(encoder.chunk), final, resource_.get());
  }
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<BudgetState> budget_;
  Schema schema_;
  ParquetSchema layout_;
  std::shared_ptr<WriteFile> file_;
  EncodingOptions options_;
  std::shared_ptr<const FooterOptions> footer_;
  std::array<Group, 2> groups_;
  std::pmr::vector<Slice> spent_;  // Of the last group, for the context that writes. The next one gets its room back.
  std::pmr::vector<int64_t> group_rows_;
  std::pmr::vector<ColumnSummary> summaries_;
  std::pmr::string bounds_;
  std::pmr::vector<ColumnEncoder> encoders_;
  std::optional<Batch> carry_;
  uint64_t carry_offset_ = 0;
  std::size_t front_ = 0, sealed_ = 0, next_write_ = 0;
  int64_t offset_ = 4;
  bool preparing_footer_ = false;
  bool eof_ = false, footer_ready_ = false, started_ = false, written_ = false;
  std::atomic<bool> cancelled_{false};
  std::mutex mutex_;
};
}

SinkExecution StartWrite(const Query& query, std::shared_ptr<WriteFile> file,
                         ParquetWriteOptions options, ExecutionOptions execution, std::shared_ptr<ParquetFileInfo> info) {
  const auto& schema = QueryAccess::OutputSchema(query);
  if (!file || schema.fields.empty() || schema.fields.size() >= INT32_MAX || !options.row_group_rows ||
      options.row_group_rows > INT32_MAX || !options.page_rows || options.page_rows > options.row_group_rows ||
      options.page_rows > INT32_MAX / 17 ||
      (options.compression != ParquetCompression::Zstd && options.compression != ParquetCompression::Snappy &&
       options.compression != ParquetCompression::Lz4Raw && options.compression != ParquetCompression::Gzip &&
       options.compression != ParquetCompression::Uncompressed))
    throw EngineError(ErrorCode::Invalid, "invalid Parquet writer options or schema");
  if (options.compression_level) {
    if (options.compression != ParquetCompression::Zstd)
      throw EngineError(ErrorCode::Invalid, "only zstd has a compression level");
    if (*options.compression_level < 1 || *options.compression_level > ZSTD_maxCLevel())
      throw EngineError(ErrorCode::Invalid, "the compression level must be from 1 to " + std::to_string(ZSTD_maxCLevel()));
  }
  CheckFieldIds(schema, options.field_ids);
  constexpr const char* codecs[] = {"uncompressed", "zstd", "snappy", "lz4_raw", "gzip"};
  auto footer = std::make_shared<const FooterOptions>(FooterOptions{std::move(options.field_ids), std::move(info)});
  const EncodingOptions encoding{options.compression, options.row_group_rows, options.page_rows, options.compression_level.value_or(1)};
  return QueryAccess::StartSink(query, [file = std::move(file), encoding, footer = std::move(footer)](const Schema& schema, std::shared_ptr<QueryBudget> budget, std::size_t preparations) {
    auto resource = std::make_shared<BudgetResource>(budget);
    return std::allocate_shared<Writer>(ResourceAllocator<Writer>(resource), resource, budget->state(), schema, file, encoding, preparations, footer);
  }, schema.fields.size(), execution, {schema.fields.size() * 2, uint64_t(options.row_group_rows) * 2,
      [&schema, encoding](const SinkProducerBound& input, size_t workers, uint64_t limit) {
        return WriterWorkingBytes(schema, encoding, input, workers, limit);
      }, "ParquetWrite", codecs[static_cast<size_t>(options.compression)]});
}
}  // namespace quixote::detail::parquet_write

namespace quixote {
void WriteParquet(const Query& query, const std::string& path, ParquetWriteOptions options, ExecutionOptions execution) {
  using namespace detail::parquet_write;
  StartWrite(query, OpenWriteFile(path, options.overwrite), options, execution).Finish();
}
QueryProfile WriteParquetWithProfile(const Query& query, const std::string& path,
                                     ParquetWriteOptions options, ExecutionOptions execution) {
  using namespace detail::parquet_write;
  execution.profile = true;
  return StartWrite(query, OpenWriteFile(path, options.overwrite), options, execution).Finish().value();
}
}  // namespace quixote
