// SPDX-License-Identifier: MIT
#include "write.h"
#include "bloom_filter.h"
#include "cancel_token.h"
#include "nested.h"
#include "dremel.h"
#include "block_codec.h"
#include "compression.h"
#include "gzip_codec.h"
#include "integer.h"
#include "write_runs.h"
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
#include <limits>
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
struct BloomWriteConfig {
  std::vector<uint8_t> selected_leaves;
  size_t selected_count = 0;
  double ratio = parquet_scan::kDefaultBloomRatio;
  uint32_t max_bytes = parquet_scan::kDefaultBloomMaxBytes;
  bool enabled() const noexcept { return selected_count != 0; }
};
bool SupportsBloomFilter(Type type) noexcept {
  return !type.is_nested() && (type.integer_bits() || type.has_byte_offsets());
}
BloomWriteConfig BuildBloomConfig(const Schema& schema, const ParquetWriteOptions& options) {
  BloomWriteConfig config;
  if (options.bloom_filter_false_positive_ratio) {
    if (options.bloom_filter_columns.empty())
      throw EngineError(ErrorCode::Invalid, "bloom_filter_false_positive_ratio requires bloom_filter_columns");
    const double r = *options.bloom_filter_false_positive_ratio;
    if (!std::isfinite(r) || r <= 0.0 || r >= 1.0)
      throw EngineError(ErrorCode::Invalid, "bloom_filter_false_positive_ratio must be between 0 and 1");
    config.ratio = r;
  }
  if (options.bloom_filter_max_bytes) {
    if (options.bloom_filter_columns.empty())
      throw EngineError(ErrorCode::Invalid, "bloom_filter_max_bytes requires bloom_filter_columns");
    const uint32_t m = *options.bloom_filter_max_bytes;
    if (m < 32u || m > parquet_scan::kMaxBloomBitsetBytes)
      throw EngineError(ErrorCode::Invalid, "bloom_filter_max_bytes must be between 32 and 8388608");
    config.max_bytes = std::bit_floor(m);
  }
  if (options.bloom_filter_columns.empty()) return config;
  std::vector<uint8_t> selected_roots(schema.fields.size(), 0);
  for (const auto& name : options.bloom_filter_columns) {
    std::optional<size_t> found;
    for (size_t i = 0; i < schema.fields.size(); ++i) {
      if (schema.fields[i].name != name) continue;
      if (found) throw EngineError(ErrorCode::Invalid, "ambiguous bloom_filter_columns entry: " + name);
      found = i;
    }
    if (!found) throw EngineError(ErrorCode::Invalid, "unknown bloom_filter_columns entry: " + name);
    if (selected_roots[*found]) throw EngineError(ErrorCode::Invalid, "bloom_filter_columns lists column twice: " + name);
    if (!SupportsBloomFilter(schema.fields[*found].type))
      throw EngineError(ErrorCode::Invalid, "Bloom filters are not supported for column " + name + " of type " +
                                                schema.fields[*found].type.ToString());
    selected_roots[*found] = 1;
  }
  const ParquetSchema layout(schema);
  config.selected_leaves.assign(layout.leaves.size(), 0);
  for (size_t l = 0; l < layout.leaves.size(); ++l) {
    if (layout.leaves[l].children.empty() && selected_roots[layout.leaves[l].root]) {
      config.selected_leaves[l] = 1;
      ++config.selected_count;
    }
  }
  return config;
}
struct EncodedBloom {
  explicit EncodedBloom(std::pmr::memory_resource* resource) : bitset(resource) {}
  std::array<std::byte, 24> header{};
  uint8_t header_size = 0;
  std::pmr::vector<uint8_t> bitset;
  bool omitted = false;
  size_t total_size() const noexcept { return header_size ? size_t(header_size) + bitset.size() : 0; }
  void Clear() noexcept { header_size = 0; omitted = false; bitset.clear(); }
  void Release() noexcept {
    header_size = 0;
    omitted = false;
    std::pmr::vector<uint8_t>(bitset.get_allocator()).swap(bitset);
  }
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

// The bytes that a leaf takes for these rows on a page without compression, about: its values, four for the length of each text, and
// one for the levels of each element of a list, which can be empty itself.
uint64_t LeafBytes(const Slice& slice, const ParquetLeaf& leaf) {
  const auto* column = &Columns(slice.batch)[leaf.root];
  const auto* type = &slice.batch.schema().fields[leaf.root].type;
  auto begin = column->offset + slice.begin, end = begin + slice.count;
  uint64_t bytes = 0;
  for (const auto child : leaf.children) {
    if (type->has_list_offsets()) {
      begin = StringOffset(*column, begin), end = StringOffset(*column, end);
      if (begin == end) return bytes;  // The columns inside can have no buffers then.
      bytes += end - begin;
    }
    type = &type->fields()[child].type;
    column = &column->children->columns[child];
    begin += column->offset, end += column->offset;
  }
  if (leaf.type.has_byte_offsets()) return bytes + StringOffset(*column, end) - StringOffset(*column, begin) + 4 * (end - begin);
  return bytes + (end - begin) * std::max<uint64_t>(ValueBitWidth(leaf.type) / 8, 1);
}
// How many rows a page gets. Long texts and lists have fewer, see PageBytes().
uint32_t PageRows(std::span<const Slice> slices, uint64_t rows, const ParquetLeaf& leaf, uint32_t most) {
  if (leaf.children.empty() && !leaf.type.has_byte_offsets()) return most;
  uint64_t bytes = 0;
  for (const auto& slice : slices) bytes += LeafBytes(slice, leaf);
  return bytes ? static_cast<uint32_t>(std::clamp<uint64_t>(rows * PageBytes().load(std::memory_order_relaxed) / bytes, 1, most)) : most;
}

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
  // Levels are not compressed, so runs save much here.
  AppendRuns(out, values, width, [&](std::span<const uint8_t> levels, std::span<std::byte> to) {
    for (size_t begin = 0, at = 0; begin < levels.size(); begin += 8) {
      // Eight levels, one in each byte. Three times, every second part moves next to the one before it, until no bits
      // are between them.
      uint64_t word = 0;
      std::memcpy(&word, levels.data() + begin, std::min<size_t>(levels.size() - begin, 8));
      if constexpr (std::endian::native == std::endian::big) word = __builtin_bswap64(word);
      word = (word & ones) | (word >> (8 - width) & ones << width);
      word = (word & twos) | (word >> (16 - 2 * width) & twos << 2 * width);
      word = (word & fours) | (word >> (32 - 4 * width) & fours << 4 * width);
      for (unsigned i = 0; i < width; ++i) to[at++] = std::byte(word >> (8 * i));
    }
  });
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
// The dictionary of a flat column covers its whole row group, but it may only be as large as so many PLAIN pages. A scan
// that needs a single row has to read it first, and that should not take much longer than reading one page. A limit in
// bytes would not do: long texts gain most from a dictionary, and their pages are large as well.
constexpr size_t kMostDictionaryPages = 2;
// The values of so many rows get a number. Those after them can use the dictionary, but add nothing to it.
constexpr size_t kMostNumbers = 1 << 20;

// What an encoder makes of a column of a row group.
struct EncodedColumn {
  explicit EncodedColumn(std::pmr::memory_resource* resource)
      : chunk(resource), pages(resource), bounds(resource), chunk_bound_bytes(resource), bloom(resource) {}
  int64_t uncompressed = 0, dictionary_bytes = 0;
  uint8_t encodings = 0;
  // Keep small pages together. Large columns move to I/O in segments so
  // growing the chunk never has to copy the whole column or hold it twice.
  std::pmr::vector<ByteBuffer> chunk;
  size_t chunk_size = 0;
  std::pmr::vector<PageSummary> pages;
  size_t coded_pages = 0;  // Those of `pages` with the numbers of dictionary entries.
  std::pmr::string bounds;
  bool column_index_usable = true;
  // The bounds of the whole chunk for the footer, set by FinishBounds.
  ChunkBounds chunk_bounds;
  std::pmr::string chunk_bound_bytes;
  int64_t null_count = 0, nan_count = 0;
  int64_t byte_array_data_bytes = 0;
  int64_t level_count = 0;
  EncodedBloom bloom;
};

class ColumnEncoder : public EncodedColumn {
 public:
  using allocator_type = std::pmr::polymorphic_allocator<std::byte>;
  explicit ColumnEncoder(allocator_type allocator)
      : EncodedColumn(allocator.resource()), lower_(allocator.resource()), upper_(allocator.resource()), raw_(allocator), levels_(allocator), runs_(allocator), encoded_(allocator), numbers_(allocator),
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
    coded_pages = 0;
    byte_array_data_bytes = 0;
    column_index = index; uncompressed = 0; encodings = 0;
    chunk.clear();
    column_rows_ = slice_index_ = slice_offset_ = 0;
    page_rows_ = 0;
    use_deltas_.reset();
    numbers_.clear();
    next_number_ = plain_bytes_ = 0;
    other_share_.reset();
    other_cost_.reset();
    first_compared_ = first_entries_ = 0;
    clear_ = copied_ = grows_ = false;
    prepared_ = false;
    encoding_done_ = false;
    bloom.Clear();
    bloom_slice_ = 0;
    bloom_offset_ = 0;
    bloom_any_ = false;
  }
  // Gives back all memory after a request was refused. The column begins again later.
  void Release() {
    auto* resource = raw_.get_allocator().resource();
    std::pmr::vector<ByteBuffer>(resource).swap(chunk);
    std::pmr::vector<PageSummary>(resource).swap(pages);
    for (auto* bytes : {&raw_, &levels_, &runs_, &encoded_}) Bytes(resource).swap(*bytes);
    for (auto* text : {&bounds, &chunk_bound_bytes, &lower_, &upper_}) std::pmr::string(resource).swap(*text);
    std::pmr::vector<uint32_t>(resource).swap(numbers_);
    bloom.Release();
    encoding_done_ = false;
    bloom_slice_ = 0;
    bloom_offset_ = 0;
    bloom_any_ = false;
    dictionary_.reset();
    compressor_.Release();
    column_index.reset();
  }
  bool BuildBloomStep(std::span<const Slice> slices, uint64_t rows, const Field& field, size_t root,
                      double ratio, uint32_t max_bytes) {
    if (bloom.bitset.empty())
      bloom.bitset.assign(parquet_scan::BloomBitsetBytes(rows, ratio, max_bytes), 0);
    const std::span<uint8_t> bitset(bloom.bitset.data(), bloom.bitset.size());
    constexpr uint64_t kBloomStepRows = 16384;
    uint64_t done = 0;
    const auto type = field.type;
    while (bloom_slice_ < slices.size() && done < kBloomStepRows) {
      const auto& slice = slices[bloom_slice_];
      const auto& col = Columns(slice.batch)[root];
      const auto idx = col.offset + slice.begin + bloom_offset_;
      const auto n = std::min(kBloomStepRows - done, slice.count - bloom_offset_);
      const auto* valid = field.nullable && col.validity.size()
                              ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
      auto feed_int = [&]<class T>() {
        const auto* values = col.values.data() + idx * sizeof(T);
        auto hash_one = [](const std::byte* src) noexcept -> uint64_t {
          T v;
          std::memcpy(&v, src, sizeof(T));
          if constexpr (sizeof(T) == 8) return parquet_scan::BloomHashInt64(static_cast<uint64_t>(v));
          else if constexpr (std::is_signed_v<T>) return parquet_scan::BloomHashInt32(static_cast<uint32_t>(static_cast<int32_t>(v)));
          else return parquet_scan::BloomHashInt32(static_cast<uint32_t>(v));
        };
        if (!valid) {
          for (uint64_t i = 0; i < n; ++i)
            parquet_scan::InsertSplitBlockBloom(bitset, hash_one(values + i * sizeof(T)));
          if (n) bloom_any_ = true;
        } else {
          for (uint64_t i = 0; i < n; ++i) {
            if (!bits::GetBit(valid, idx + i)) continue;
            parquet_scan::InsertSplitBlockBloom(bitset, hash_one(values + i * sizeof(T)));
            bloom_any_ = true;
          }
        }
      };
      if (type.has_byte_offsets()) {
        const auto* data = reinterpret_cast<const char*>(col.values.data());
        const auto* offsets = col.offsets.data();
        if (!valid) {
          for (uint64_t i = 0; i < n; ++i) {
            const auto start = StringOffset(offsets, idx + i, col.offset_width);
            const auto end = StringOffset(offsets, idx + i + 1, col.offset_width);
            const std::string_view sv(end == start ? "" : data + start, end - start);
            parquet_scan::InsertSplitBlockBloom(bitset, parquet_scan::BloomHashBytes(sv));
          }
          if (n) bloom_any_ = true;
        } else {
          for (uint64_t i = 0; i < n; ++i) {
            if (!bits::GetBit(valid, idx + i)) continue;
            const auto start = StringOffset(offsets, idx + i, col.offset_width);
            const auto end = StringOffset(offsets, idx + i + 1, col.offset_width);
            const std::string_view sv(end == start ? "" : data + start, end - start);
            parquet_scan::InsertSplitBlockBloom(bitset, parquet_scan::BloomHashBytes(sv));
            bloom_any_ = true;
          }
        }
      } else {
        switch (type.id()) {
          case TypeId::Int8: feed_int.template operator()<int8_t>(); break;
          case TypeId::UInt8: feed_int.template operator()<uint8_t>(); break;
          case TypeId::Int16: feed_int.template operator()<int16_t>(); break;
          case TypeId::UInt16: feed_int.template operator()<uint16_t>(); break;
          case TypeId::Int32: feed_int.template operator()<int32_t>(); break;
          case TypeId::UInt32: feed_int.template operator()<uint32_t>(); break;
          case TypeId::Int64: feed_int.template operator()<int64_t>(); break;
          case TypeId::UInt64: feed_int.template operator()<uint64_t>(); break;
          default: break;
        }
      }
      done += n;
      bloom_offset_ += n;
      if (bloom_offset_ == slice.count) { ++bloom_slice_; bloom_offset_ = 0; }
    }
    if (bloom_slice_ < slices.size()) return false;
    if (!bloom_any_) {
      bloom.Release();
      return true;
    }
    const size_t final_bytes = parquet_scan::FoldSplitBlockBloom(bloom.bitset, ratio);
    if (final_bytes < bloom.bitset.size()) {
      try {
        std::pmr::vector<uint8_t> compact(bloom.bitset.get_allocator());
        compact.assign(bloom.bitset.begin(), bloom.bitset.begin() + final_bytes);
        bloom.bitset.swap(compact);
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit) throw;
        bloom.bitset.resize(final_bytes);
      }
    }
    bloom.header_size = parquet_scan::WriteBloomHeader(bloom.header, static_cast<uint32_t>(bloom.bitset.size()));
    return true;
  }
  void ResetBloomProgress() noexcept {
    bloom_slice_ = 0;
    bloom_offset_ = 0;
    bloom_any_ = false;
  }
  bool encoding_done_ = false;
  bool Encode(std::span<const Slice> slices, uint64_t rows, const Schema& schema, const ParquetLeaf& leaf, EncodingOptions options) {
    if (!page_rows_) page_rows_ = PageRows(slices, rows, leaf, options.page_rows);
    options.page_rows = page_rows_;
    source_index_ = leaf.root;
    compressor_.zstd_level = options.zstd_level;
    if (!prepared_) {
      prepared_ = !leaf.children.empty() || !HasDictionary(leaf.type) || rows <= options.page_rows ||
                  NumberPage(slices, rows, schema.fields[source_index_], options);
      if (!prepared_) return false;
    }
    if (pages.empty()) pages.reserve((rows - 1) / options.page_rows + 1);
    pages.push_back({static_cast<int64_t>(column_rows_)});
    lower_.clear();
    upper_.clear();
    if (!leaf.children.empty()) return EncodeNested(slices, rows, schema.fields[source_index_], leaf, options);
    const auto type = schema.fields[source_index_].type;
    if (type == Type::Boolean)
      return EncodeBooleans(slices, rows, schema.fields[source_index_].nullable, options);
    if (HasDictionary(type))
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
        input = {column.values.data() + index * sizeof(Word), static_cast<size_t>(count * sizeof(Word))};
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
  ByteBuffer& StartPage(size_t payload) {
    constexpr size_t segment_size = 64 * 1024;
    if (chunk.empty() || chunk.back().size() >= segment_size || payload >= segment_size) {
      auto& part = chunk.emplace_back(chunk.get_allocator().resource());
      // Leave room for the compact page header before appending the payload.
      if (payload >= segment_size) part.Reserve(payload + 64);
    }
    return chunk.back();
  }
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
  void FloatBounds() {
    Float low = std::numeric_limits<Float>::infinity(), high = -low;
    for (size_t i = 0; i < raw_.size(); i += sizeof(Float)) {
      std::array<std::byte, sizeof(Float)> bytes;
      std::memcpy(bytes.data(), raw_.data() + i, sizeof(Float));
      if constexpr (std::endian::native == std::endian::big) std::ranges::reverse(bytes);
      const auto x = std::bit_cast<Float>(bytes);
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
    std::pmr::vector<std::string_view> texts(resource);
    const auto& type = leaf.type;
    const int decimal_width = type.precision() <= 9 ? 4 : type.precision() <= 18 ? 8 : 16;
    Int128 low = 0, high = 0;
    size_t present = 0;
    raw_.clear();
    // Values that are next to each other in the same column are added together.
    const Column* from = nullptr;
    uint64_t first = 0, together = 0;
    const auto append = [&] {
      if (together) AppendWords(type, from->values.data(), nullptr, from->offset + first, together, raw_);
    };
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
      } else if (type.has_byte_offsets()) texts.push_back(*StringAt(*col, row));
      else if (col == from && row == first + together) ++together;
      else {
        append();
        from = col; first = row; together = 1;
      }
      ++present;
    };
    const auto count = std::min<uint64_t>(options.page_rows, rows - column_rows_);
    for (uint64_t i = 0; i < count; ++i) {
      const auto& slice = slices[slice_index_];
      Shred(root, Columns(slice.batch)[leaf.root], slice.begin + slice_offset_, leaf.children, 0, 0, 0, emit);
      if (++slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
    }
    append();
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
      encoding = EncodeDictionaryPage(type, texts, options);
    }
    if (defs.size() > static_cast<uint64_t>(INT64_MAX - level_count))
      throw EngineError(ErrorCode::ResourceLimit, "Parquet leaf count exceeds format limit");
    level_count += defs.size();
    return FinishPage(rows, defs.size(), present, encoding, raw_, options.compression, encoded_,
                      0, rep_bytes, count);
  }
  // Flat columns of these types look for a dictionary before they write their pages.
  static bool HasDictionary(Type type) {
    return (type.integer_bits() && type != Type::Int64) || type.is_floating() || type.has_byte_offsets() ||
           type == Type::Date64() || type.has_unit();
  }

  // Moves on by `count` rows and collects their values without the nulls: texts in `texts`, and all others in raw_ as the
  // words of a PLAIN page. `levels` gets a bit for each row, if any.
  void Gather(std::span<const Slice> slices, uint64_t count, const Field& field, uint8_t* levels,
              std::pmr::vector<std::string_view>& texts) {
    uint64_t row = 0;
    while (row < count) {
      const auto& slice = slices[slice_index_];
      const auto& column = Columns(slice.batch)[source_index_];
      const auto index = column.offset + slice.begin + slice_offset_;
      const auto length = std::min(count - row, slice.count - slice_offset_);
      const auto* valid = field.nullable && column.validity.size() ?
          reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
      if (levels) CopyLevels(valid, index, length, levels, row);
      if (!field.type.has_byte_offsets()) AppendWords(field.type, column.values.data(), valid, index, length, raw_);
      else {
        if (length == count && !valid) texts.reserve(texts.size() + length);
        const auto* data = reinterpret_cast<const char*>(column.values.data());
        const auto* offsets = column.offsets.data();
        for (uint64_t i = 0; i < length; ++i) {
          if (valid && !bits::GetBit(valid, index + i)) continue;
          const auto start = StringOffset(offsets, index + i, column.offset_width);
          const auto end = StringOffset(offsets, index + i + 1, column.offset_width);
          texts.emplace_back(end == start ? "" : data + start, end - start);
        }
      }
      row += length;
      slice_offset_ += length;
      if (slice_offset_ == slice.count) { ++slice_index_; slice_offset_ = 0; }
    }
  }

  // Before the first page: numbers the values of a column, with each call the rows of one page at most. The answer is true at the
  // end. If a dictionary is worth it, its page is written then, and dictionary_ and numbers_ stay for the other pages.
  bool NumberPage(std::span<const Slice> slices, uint64_t rows, const Field& field, const EncodingOptions& options) {
    bool more = false;
    try {
      if (!column_rows_) {
        dictionary_ = std::allocate_shared<WriteDictionary>(raw_.get_allocator(), raw_.get_allocator().resource());
        numbers_.reserve(std::min<uint64_t>(rows, kMostNumbers));
      }
      std::pmr::vector<std::string_view> texts(raw_.get_allocator().resource());
      // A page can have more rows than get a number.
      const auto numbered = std::min<uint64_t>(rows, kMostNumbers);
      const auto count = std::min<uint64_t>(options.page_rows, numbered - column_rows_);
      raw_.clear();
      Gather(slices, count, field, nullptr, texts);
      const PageValues values{texts, raw_, WordSize(field.type)};
      column_rows_ += count;
      if (!AddValues(field.type, values, double(rows) / column_rows_, options.page_rows, options.compression)) dictionary_.reset();
      more = dictionary_ && column_rows_ < numbered;
      if (!more && dictionary_ && (TooLargeForItsPages(WordSize(field.type), options.page_rows) || !ChooseDictionary(slices, rows, field, options)))
        dictionary_.reset();
    } catch (const EngineError& error) {
      // An optional trial must fit the current query grant.
      if (error.code() != ErrorCode::ResourceLimit) throw;
      dictionary_.reset();
      more = false;
      // The page of the dictionary can be there in part. It is the first one of the column.
      chunk.clear();
      chunk_size = dictionary_bytes = uncompressed = 0;
      encodings = 0;
    }
    if (more) return false;
    // Not only cleared: with a small limit, the pages need this memory now. And how large a buffer gets when it grows
    // depends on what it held before, and on the standard library. So the pages begin as if nothing had been compared.
    Bytes(raw_.get_allocator()).swap(raw_);
    Bytes(encoded_.get_allocator()).swap(encoded_);
    if (!dictionary_) {
      FreeNumbers();
      compressor_.Release();
    }
    column_rows_ = slice_index_ = slice_offset_ = 0;
    use_deltas_.reset();  // That was for the page that has been compared.
    return true;
  }

  // Of a page with NULLs, only the other rows take room. How many there are is known at the end.
  bool TooLargeForItsPages(size_t lane, size_t page_rows) const {
    const auto pages = double(column_rows_) / page_rows;
    return dictionary_->size() * pages > double(kMostDictionaryPages) * numbers_.size() ||
           dictionary_->bytes(lane) * pages > double(kMostDictionaryPages) * plain_bytes_;
  }

  void FreeNumbers() { std::pmr::vector<uint32_t>(numbers_.get_allocator()).swap(numbers_); }

  // Numbers the values of a page and adds the new ones to the dictionary. The answer is false if the dictionary gets too
  // large, or if the column will probably be smaller without it: `scale` is how many times as many rows it has in all.
  bool AddValues(Type type, const PageValues& values, double scale, size_t page_rows, ParquetCompression compression) {
    if (values.empty()) return true;
    const auto lane = values.lane;
    const auto before = numbers_.size();
    if (!before && lane && !type.is_floating()) {
      const auto [low, high] = WordBounds(type, values.words);
      dictionary_->Expect(low, high, lane);
    }
    numbers_.resize(before + values.size());
    const auto numbers = std::span(numbers_).subspan(before);
    if (lane) plain_bytes_ += values.words.size();
    else for (const auto value : values.texts) plain_bytes_ += value.size() + 4;
    const bool enough = scale <= 1 || (numbers_.size() >= 4096 && values.size() >= 512);  // To judge by.
    if (!other_share_ && enough) {  // How much of PLAIN deltas take. For texts and floats that is not known yet.
      other_share_ = 1;
      Bytes deltas(raw_.get_allocator());
      if (std::endian::native == std::endian::little && lane && !type.is_floating() && TryEncodeDelta(raw_, 8 * lane, deltas))
        other_share_ = double(deltas.size()) / raw_.size();
    }
    const auto now = double(numbers_.size());
    const auto loses = [&](double entries, double bytes) {
      return bytes + now * scale * std::bit_width(static_cast<uint64_t>(entries) - 1) / 8 >= plain_bytes_ * scale * other_share_.value_or(1);
    };
    const auto most_entries = kMostDictionaryPages * page_rows;
    const auto most_bytes = plain_bytes_ / now * most_entries;

    // Many dictionaries lose with their first few values, so the first batches are small. How many of the last ones are
    // new tells how many different ones may follow.
    const auto tail = std::min((values.size() + 1) / 2, WriteDictionary::kBatch), head = values.size() - tail;
    size_t known = 0;
    for (size_t begin = 0, count, step = before ? head : 16; begin < values.size(); begin += count, step *= 4) {
      if (begin == head) known = dictionary_->size();
      count = begin < head ? std::min(step, head - begin) : tail;
      NumberValues(values.Part(begin, count), true, *dictionary_, numbers.subspan(begin, count));
      const auto entries = dictionary_->size(), bytes = dictionary_->bytes(lane);
      if (entries > most_entries || bytes > most_bytes || loses(entries, bytes)) return false;
    }

    if (!before) first_entries_ = dictionary_->size();
    if (!enough) return true;
    const auto entries = double(dictionary_->size()), bytes = double(dictionary_->bytes(lane));
    // If new ones come more and more seldom, there is an end to them. In a sorted column they keep coming.
    const auto fresh = (entries - known) / tail;
    auto at_the_end = entries + now * (scale - 1) * fresh;
    if (entries > 1.3 * fresh * now) at_the_end = std::min(at_the_end, entries / (1 - fresh));
    // If the values come at random, there are so many different ones, within 5%. And then this share of the last ones is
    // new, give or take what a sample of them allows. It falls with each row, so this is the share in the middle of them.
    const auto random = entries + entries * entries * entries / (2 * now * std::max(now - entries, 1.0));
    const auto share = std::exp((tail / 2.0 - now) / random);
    const bool at_random = random < at_the_end && fresh <= share + 0.01 + 4 * std::sqrt(share * (1 - share) / tail);
    if (at_random) at_the_end = random;
    // These are estimates, so it has to be clearly too much.
    if (at_the_end * bytes / entries > (at_random ? 1.1 : 1.5) * most_bytes || loses(at_the_end, at_the_end * bytes / entries)) return false;
    // Fixed-width values: no codec makes up for five times the size, because it finds the same repetition in the numbers.
    // Of texts nobody knows yet what their prefixes save.
    const auto numbers_size = now * scale * std::bit_width(static_cast<uint64_t>(at_the_end) - 1) / 8;
    clear_ = lane && 5 * (at_the_end * bytes / entries + numbers_size) < plain_bytes_ * scale * other_share_.value_or(1);
    // One or two new values at the end of the first page can be the last ones. The next page will tell.
    const bool grew = std::exchange(grows_, before ? entries > first_entries_ : entries > known + 2);
    if (scale <= 1 || clear_) return true;
    // Compare this page after compression as well. That saves the work for the others if the dictionary will lose. And
    // compare it again if the first new value on a later page makes it harder to win. The estimate gets a fifth more room,
    // but not where all sizes are known: numbers that no codec makes smaller, and the words that they stand for.
    if (!other_cost_) {
      first_compared_ = before;
      compared_ = values.size();
      other_cost_ = OtherCost(type, values, compression);
    } else if (!copied_ || lane != 4 || grew || !grows_) return true;
    const double room = copied_ && lane == 4 ? 1 : 1.2;
    return NumbersCost(compression) * now * scale / compared_ + EntriesCost(lane, compression) * at_the_end / entries <
           room * *other_cost_ * OtherWeight(lane) * now * scale / compared_;
  }

  // What a page costs with the best other encoding. Values that are words have to be in raw_, which changes.
  double OtherCost(Type type, const PageValues& values, ParquetCompression compression) {
    Bytes page(raw_.get_allocator());
    std::shared_ptr<WriteDictionary> none;
    int64_t ignored = 0;
    copied_ = false;
    tried_size_.reset();
    const bool plain = EncodePageValues(type, values, false, none, page, raw_, ignored, false) == Plain &&
                       !TryDeltas(type, values.size(), compression);
    const auto size = raw_.size(), compressed = tried_size_ ? *tried_size_ : CompressedSize(raw_, compression);
    if (type.is_floating() && compression != ParquetCompression::Uncompressed) {
      SplitStreams(raw_, values.lane, page);
      const auto split = CompressedSize(page, compression);
      if (split < compressed) return PageCost(split, size);
    }
    copied_ = plain && values.lane && compressed == size;
    return PageCost(compressed, size);
  }
  // Readers only copy words that are plain and that the codec does not make smaller. With a dictionary they have to look
  // up each one. So it has to save a third there, and such a page counts for less than it has. For words of four bytes a
  // third is not enough: with 3,000 different ones, a sum took 1.2 times the cycles and the write 1.5 times. If the first
  // page has all of them, a dictionary is no more work than it is for one page. Otherwise it has to save two thirds.
  double OtherWeight(size_t lane) const { return !copied_ ? 1 : lane == 4 && grows_ ? 1 / 3.0 : 2 / 3.0; }
  // What the numbers of the same page cost, and the dictionary.
  double NumbersCost(ParquetCompression compression) {
    Bytes page(raw_.get_allocator());
    EncodeNumbers(std::span(numbers_).subspan(first_compared_, compared_), dictionary_->size(), page);
    return PageCost(page, compression);
  }
  double EntriesCost(size_t lane, ParquetCompression compression) {
    Bytes page(raw_.get_allocator());
    AppendEntries(*dictionary_, lane, page);
    return PageCost(page, compression);
  }

  // What a page costs its readers: the bytes in the file, and a little for each byte that they have to unpack. So a few
  // bytes less in the file do not outweigh many more to read, as with two short texts that take turns.
  static double PageCost(size_t compressed, size_t unpacked) { return compressed + unpacked / 32.0; }
  double PageCost(const Bytes& page, ParquetCompression compression) {
    return PageCost(CompressedSize(page, compression), page.size());
  }
  size_t CompressedSize(const Bytes& page, ParquetCompression compression) {
    Bytes trial(page.get_allocator());
    return CompressedSize(page, compression, trial);
  }

  // Writes the page of the dictionary if the column is better off with it. The numbers and the best other encoding are
  // compared after compression, for as many values as a page has. The dictionary itself is there already.
  bool ChooseDictionary(std::span<const Slice> slices, uint64_t rows, const Field& field, const EncodingOptions& options) {
    if (numbers_.empty()) return false;
    const auto type = field.type;
    const auto lane = WordSize(type);
    const auto compression = options.compression;
    const auto count = std::min<size_t>(numbers_.size(), options.page_rows);
    // With the dictionary in memory, there must still be room to write the pages: for the values of one and all numbers.
    Bytes room(raw_.get_allocator());
    room.reserve(2 * sizeof(std::string_view) * count + MostNumbersSize(numbers_.size(), dictionary_->size()));
    if (!clear_ && !other_cost_) {
      compared_ = count;
      std::pmr::vector<std::string_view> texts(raw_.get_allocator().resource());
      raw_.clear();
      slice_index_ = slice_offset_ = 0;
      for (uint64_t row = 0; PageValues{texts, raw_, lane}.size() < compared_;) {
        const auto step = std::min<uint64_t>(options.page_rows, rows - row);
        Gather(slices, step, field, nullptr, texts);
        row += step;
      }
      raw_.resize(compared_ * lane);
      other_cost_ = OtherCost(type, PageValues{texts, raw_, lane}.Part(0, compared_), compression);
    }
    const auto saved = clear_ ? std::numeric_limits<double>::infinity() : *other_cost_ * OtherWeight(lane) - NumbersCost(compression);
    if (saved <= 0) return false;

    Bytes page(raw_.get_allocator()), compressed(raw_.get_allocator());
    page.reserve(dictionary_->bytes(lane));
    AppendEntries(*dictionary_, lane, page);
    std::span<const std::byte> payload = page;
    if (compression != ParquetCompression::Uncompressed) payload = compressor_.Encode(compression, page, compressed);
    if (!clear_ && PageCost(payload.size(), page.size()) >= saved * numbers_.size() / compared_) return false;
    WriteDictionaryPage(dictionary_->size(), page.size(), payload);
    return true;
  }

  void WriteDictionaryPage(size_t entries, size_t size, std::span<const std::byte> payload) {
    if (payload.size() > INT32_MAX)
      throw EngineError(ErrorCode::ResourceLimit, "encoded Parquet dictionary exceeds format limit");
    auto& part = StartPage(payload.size());
    AppendDictionaryHeader(part, entries, size, payload.size());
    uncompressed += part.size() + size;
    part.Append(payload);
    dictionary_bytes = chunk_size = part.size();
    encodings |= Plain;
  }

  bool EncodeDictionaryOrDelta(std::span<const Slice> slices, uint64_t rows, const Field& field,
                               const EncodingOptions& options) {
    const auto count = std::min<uint64_t>(options.page_rows, rows - column_rows_);
    const auto level_prefix = StartLevels(count, field.nullable);
    std::pmr::vector<std::string_view> texts(raw_.get_allocator().resource());
    raw_.clear();
    Gather(slices, count, field, field.nullable ? reinterpret_cast<uint8_t*>(levels_.data()) + level_prefix : nullptr, texts);
    const auto type = field.type;
    const PageValues values{texts, raw_, WordSize(type)};
    auto encoding = Dictionary;
    if (rows <= options.page_rows) encoding = EncodeDictionaryPage(type, texts, options);  // The only page.
    else {
      BoundPage(type, values);
      if (!UseNumbers(values)) {
        Bytes none(raw_.get_allocator());
        encoding = EncodePageValues(type, values, false, dictionary_, none, raw_, byte_array_data_bytes, false);
        if (encoding == Plain && TryDeltas(type, values.size(), options.compression)) encoding = Delta;
      } else for (const auto value : texts) byte_array_data_bytes += value.size();
    }
    return FinishPage(rows, count, values.size(), encoding, raw_, options.compression, encoded_,
                      type.is_floating() && encoding == Plain ? ValueBitWidth(type) / 8 : 0);
  }

  // Replaces a page by the numbers of its values, if the column has a dictionary and all of them are in it.
  bool UseNumbers(const PageValues& values) {
    if (!dictionary_ || values.empty()) return false;
    std::pmr::vector<uint32_t> found(raw_.get_allocator().resource());
    std::span<const uint32_t> numbers;
    if (next_number_ + values.size() <= numbers_.size()) {
      numbers = std::span(numbers_).subspan(next_number_, values.size());
      next_number_ += values.size();
    } else {  // Of a very large row group.
      next_number_ = numbers_.size();
      found.resize(values.size());
      if (!NumberValues(values, false, *dictionary_, found)) return false;
      numbers = found;
    }
    EncodeNumbers(numbers, dictionary_->size(), encoded_);
    raw_.assign(encoded_.begin(), encoded_.end());
    return true;
  }

  void BoundPage(Type type, const PageValues& values) {
    if (values.empty()) return;
    if (type == Type::Float32) return FloatBounds<float>();
    if (type == Type::Float64) return FloatBounds<double>();
    if (values.lane) {
      const auto [low, high] = WordBounds(type, values.words);
      IntegerBound(lower_, low, values.lane);
      IntegerBound(upper_, high, values.lane);
      return;
    }
    const auto [lo, hi] = std::ranges::minmax_element(values.texts);
    if (!low_bytes_ || *lo < *low_bytes_) low_bytes_ = *lo;
    if (!high_bytes_ || *hi > *high_bytes_) high_bytes_ = *hi;
    // The index has no way to leave out the upper bound of a single page.
    const auto cut = AppendByteBounds(lower_, type, *lo, *hi);
    column_index_usable &= cut.has_upper;
    upper_.assign(cut.Upper(lower_));
    lower_.resize(cut.lower_size);
  }

  // A page of a nested column, or the only one. The dictionary has the values of the first page.
  ValueEncoding EncodeDictionaryPage(Type type, std::span<const std::string_view> texts,
                                     const EncodingOptions& options) {
    const PageValues values{texts, raw_, WordSize(type)};
    BoundPage(type, values);
    Bytes dictionary(raw_.get_allocator().resource());
    auto encoding = EncodePageValues(type, values, !column_rows_, dictionary_, dictionary, raw_,
                                     byte_array_data_bytes);
    if (!dictionary.empty()) {
      std::span<const std::byte> payload = dictionary;
      if (options.compression != ParquetCompression::Uncompressed)
        payload = compressor_.Encode(options.compression, dictionary, encoded_);
      WriteDictionaryPage(dictionary_->size(), dictionary.size(), payload);
    }
    if (encoding == Plain && TryDeltas(type, values.size(), options.compression)) encoding = Delta;
    return encoding;
  }

  // The bytes of each value apart: first those with the lowest place of all values, then the next ones.
  static void SplitStreams(std::span<const std::byte> plain, size_t width, Bytes& split) {
    split.resize(plain.size());
    const auto count = plain.size() / width;
    for (size_t lane = 0; lane < width; ++lane)
      for (size_t i = 0; i < count; ++i)
        split[lane * count + i] = plain[i * width + lane];
  }

  size_t CompressedSize(std::span<const std::byte> page, ParquetCompression compression, Bytes& output) {
    if (compression == ParquetCompression::Uncompressed) return page.size();
    return std::min(page.size(), compressor_.Encode(compression, page, output).size());
  }

  // Turns a page of plain integers into deltas if that saves at least a sixteenth. Less is not worth the time to write
  // and read them. A codec can do better with the plain values, above all if they repeat, so the sizes are compared
  // after compression. That takes time, so it is not done for every page. The first page decides, and a later one only
  // if it looks different: if deltas save less of it, or if a few of its plain values compress better. Pages with few
  // values stay plain.
  bool TryDeltas(Type type, size_t count, ParquetCompression compression) {
    if (type.is_floating() || type.has_byte_offsets()) return false;
    if (type == Type::Int32 || type == Type::Date64()) return false;  // Tried already, see EncodePageValues.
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
          const auto plain = CompressedSize(raw_, compression, encoded_);
          use = worth(coded, plain);
          tried_size_ = use ? coded : plain;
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
      tried_size_.reset();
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
      PageTooLarge();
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
          Bytes split(resource), trial(resource);
          SplitStreams(plain, split_width, split);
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
    coded_pages += encoding == Dictionary;
    part.Append(levels);
    part.Append(values);
    auto& page = pages.back();
    if (part.size() - before > INT32_MAX)
      PageTooLarge();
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
    if (column_rows_ < rows) return false;
    // Retire borrowed keys outside the writer lock, before releasing the group.
    dictionary_.reset();
    FreeNumbers();  // With a small limit, the next column needs this memory.
    return true;
  }
  size_t source_index_ = 0;
  Bytes raw_, levels_, runs_, encoded_;
  Compressor compressor_;
  std::shared_ptr<WriteDictionary> dictionary_;
  std::pmr::vector<uint32_t> numbers_;  // Of all values of a flat column with a dictionary, page after page.
  size_t next_number_ = 0;
  uint64_t plain_bytes_ = 0;  // Of the values that have a number.
  std::optional<double> other_share_;
  std::optional<double> other_cost_;  // Of the page that is compared.
  size_t first_compared_ = 0, compared_ = 0;  // Its first number, and how many it has.
  bool clear_ = false;  // Whether the dictionary wins by so much that nothing has to be compared.
  bool copied_ = false;  // Whether readers would only copy the values of the page that is compared.
  size_t first_entries_ = 0;  // How many values the dictionary has after the first page.
  bool grows_ = false;        // Whether later pages have more of them, as far as is known.
  bool prepared_ = false;
  uint64_t column_rows_ = 0, slice_offset_ = 0;
  uint32_t page_rows_ = 0;  // Of this column in this row group, once it is known.
  std::size_t slice_index_ = 0;
  std::size_t bloom_slice_ = 0;
  uint64_t bloom_offset_ = 0;
  bool bloom_any_ = false;
  std::optional<bool> use_deltas_;
  std::optional<size_t> tried_size_;  // Of the page in raw_ after compression, if TryDeltas has compared it.
  double delta_share_ = 0, plain_sample_ = 0;  // Of the page that decided: what deltas took of it, and some plain values.
};

uint64_t MaxBloomBitset(const EncodingOptions& options, const BloomWriteConfig* bloom) {
  return bloom ? parquet_scan::BloomBitsetBytes(options.row_group_rows, bloom->ratio, bloom->max_bytes) : 0;
}

uint64_t EncoderAllowance(const Schema& schema, const EncodingOptions& options, const BloomWriteConfig* bloom) {
  // Per-page dictionary nodes, value views, levels and length streams plus
  // the compressor workspace. Raw string bytes are counted from their spans.
  // A dictionary takes about 64 bytes for each entry with its table, and four for each number.
  const auto bytes = uint64_t(options.page_rows) * (160 + 64 * kMostDictionaryPages) + (1u << 20) +
                     4 * std::min<uint64_t>(options.row_group_rows, kMostNumbers) + MaxBloomBitset(options, bloom);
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

// Grow geometrically only when `out` cannot hold `extra` more elements or bytes, so callers
// can reserve ahead of non-throwing appends without triggering O(N^2) exact-size copies.
// The old place and the new one are there at once. If there is no memory for twice as much, an eighth more has to do.
template <class Container>
void ReserveMore(Container& out, size_t extra) {
  const size_t size = out.size();
  const size_t cap = out.capacity();
  if (extra <= cap - size) return;
  const size_t max_cap = out.max_size();
  if (extra > max_cap - size)
    throw EngineError(ErrorCode::ResourceLimit, "Parquet writer metadata exceeds capacity limit");
  const size_t need = size + extra;
  const size_t doubled = cap <= max_cap / 2 ? cap * 2 : max_cap;
  const size_t little = std::max(need, cap + std::min(cap / 8, max_cap - cap));
  if (little < doubled) try {
    return out.reserve(doubled);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
  out.reserve(little);
}

class Writer final : public QuerySink {
 public:
  Writer(std::shared_ptr<BudgetResource> resource, std::shared_ptr<BudgetState> budget, Schema schema,
         std::shared_ptr<WriteFile> file, EncodingOptions options, std::size_t preparations,
         std::shared_ptr<const FooterOptions> footer, std::shared_ptr<const BloomWriteConfig> bloom)
      : resource_(std::move(resource)), budget_(std::move(budget)), schema_(std::move(schema)), layout_(schema_),
        file_(std::move(file)), options_(options), footer_(std::move(footer)), bloom_(std::move(bloom)),
        groups_(resource_.get()),
        group_rows_(resource_.get()), summaries_(resource_.get()), bounds_(resource_.get()),
        spool_(resource_.get(), budget_->limit), encoders_(EncoderCount(preparations), resource_.get()) {
    if (bloom_) bloom_spool_.emplace(resource_.get(), budget_->limit);
    // So many that each encoder has a column, although some columns take much longer than others.
    const auto columns = layout_.leaves.size(), many = encoders_.size() > 1 ? std::min<size_t>(4 * encoders_.size() / columns + 2, 64) : 1;
    groups_.reserve(many);
    for (size_t i = 0; i < many; ++i) groups_.emplace_back(resource_.get(), columns);
    allowed_ = encoders_.size();
  }

  // Takes rows if it can, and otherwise encodes a page of a column. Who waits here, and what wakes it:
  //
  // - The footer is made, or a small grant waits for the file: the one who has done that wakes.
  // - There are no rows: the stage before this one wakes when it has some, or when it has ended.
  // - There is no room for a further group, or no place in the ring: Write() wakes when the oldest group is done. As long as there
  //   is a full group, somebody works on it or can.
  // - No column is free: whoever fills a group wakes, and so does whoever gives a column back. After a refusal only the oldest
  //   group counts, so Write() wakes for the next one.
  // - The context is one too many for a single group: whoever fills the next one wakes.
  // - After a refusal, enough encoders are at work: each one wakes when it finishes or gives its column back, because it can be
  //   one too many for what is left.
  // - The only encoder left has the next column of the file ready: Write() takes it, and wakes if there is another column to make.
  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t index) override {
    if (cancelled_) return InvokeResult::Cancelled;
    std::unique_lock lock(mutex_);
    if (footer_ready_) return InvokeResult::Finished;
    if (preparing_footer_ || wait_for_chunk_) return InvokeResult::Waiting;
    if (index >= encoders_.size()) return InvokeResult::Finished;
    // Only sealed groups are visible to encoders. A slot is not recycled until
    // every encoded column, including its borrowed statistics, has moved to I/O.
    if (!eof_ && sealed_ < groups_.size() && (!sealed_ || (!tight_ && HasRoomForGroup()))) {
      auto& group = groups_[(front_ + sealed_) % groups_.size()];
      // Takes all batches that are there, up to the end of the group.
      bool wake = false, consumed = false;
      do {
        if (!carry_) {
          std::lock_guard output_lock(output.mutex);
          carry_ = output.TakeBatch();
          if (!carry_) {
            eof_ = output.finished;
            break;
          }
          wake = true;
          if (auto* op = ProfileScope::Current()) op->Input(carry_->num_rows());
        }
        consumed = true;
        if (!group.rows) if (auto* op = ProfileScope::Current()) group.profile_start = op->owner.Now();
        const auto begin = carry_offset_, count = std::min<uint64_t>(options_.row_group_rows - group.rows, carry_->num_rows() - begin);
        if (count) group.slices.push_back({*carry_, begin, count});
        group.rows += count;
        group.bytes += SliceBytes(*carry_, begin, count);
        most_bytes_ = std::max(most_bytes_, group.bytes);
        carry_offset_ = begin + count;
        if (carry_offset_ == carry_->num_rows()) { carry_.reset(); carry_offset_ = 0; }
      } while (group.rows < options_.row_group_rows && (!sealed_ || HasRoomForGroup()));
      const bool full = group.rows == options_.row_group_rows || (eof_ && group.rows);
      if (full) ++sealed_;
      wake |= full || eof_;
      if (wake || consumed) {
        lock.unlock();
        if (wake) query.Wake();
        return InvokeResult::Ready;
      }
    }
    if (eof_ && !sealed_) {
      preparing_footer_ = true;
      lock.unlock();
      if (bloom_bytes_ > INT64_MAX - offset_ || index_bytes_ > INT64_MAX - offset_ - bloom_bytes_)
        throw EngineError(ErrorCode::ResourceLimit, "Parquet indexes exceed format limit");
      auto& footer = encoders_[0].StartPage(0);
      AppendFooter(footer, schema_, options_.compression, group_rows_, summaries_, bounds_, offset_ + bloom_bytes_,
                   footer_->field_ids, offset_);
      encoders_[0].chunk_size = footer.size();
      if (footer_->info) Describe(footer.size());
      lock.lock(); footer_ready_ = true; lock.unlock();
      query.Wake(); return InvokeResult::Finished;
    }
    auto& encoder = encoders_[index];
    if (!encoder.column_index) {
      // A single encoder lets the column that it has finished go to the file before it makes the next one.
      if (working_ >= allowed_ || (allowed_ == 1 && sealed_ && groups_[front_].done[next_write_])) return InvokeResult::Waiting;
      // Each encoder keeps its buffers. So for a single group there are no more of them than columns.
      if (sealed_ == 1 && index >= layout_.leaves.size()) return InvokeResult::Waiting;
      for (size_t i = 0; i < (tight_ ? std::min<size_t>(sealed_, 1) : sealed_) && !encoder.column_index; ++i) {
        const auto slot = (front_ + i) % groups_.size();
        if (const auto column = groups_[slot].Claim()) encoder.Start(*column), encoder.group_slot = slot;
      }
      if (!encoder.column_index) return InvokeResult::Waiting;
      ++working_;
    }
    auto& group = groups_[encoder.group_slot];
    lock.unlock();
    const auto column = *encoder.column_index;
    const auto& leaf = layout_.leaves[column];
    std::shared_ptr<EncodedColumn> result;
    try {
      if (!encoder.encoding_done_) {
        if (!encoder.Encode(group.slices, group.rows, schema_, leaf, options_)) return InvokeResult::Ready;
        encoder.FinishBounds(leaf.type);
        encoder.encoding_done_ = true;
      }
      if (bloom_ && bloom_->selected_leaves[column] && encoder.null_count < static_cast<int64_t>(group.rows)) {
        try {
          if (!encoder.BuildBloomStep(group.slices, group.rows, schema_.fields[leaf.root], leaf.root,
                                      bloom_->ratio, bloom_->max_bytes))
            return InvokeResult::Ready;
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
          if (ShedOrOmitBloom(encoder)) {
            query.Wake();
            return InvokeResult::Ready;
          }
        }
      }
      try {
        result = std::allocate_shared<EncodedColumn>(ResourceAllocator<EncodedColumn>(resource_), std::move(static_cast<EncodedColumn&>(encoder)));
      } catch (const EngineError& error) {
        if (error.code() != ErrorCode::ResourceLimit || !encoder.bloom.total_size()) throw;
        encoder.bloom.Release();
        encoder.bloom.omitted = true;
        result = std::allocate_shared<EncodedColumn>(ResourceAllocator<EncodedColumn>(resource_), std::move(static_cast<EncodedColumn&>(encoder)));
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit || !GiveBack(encoder)) throw;
      query.Wake();  // This context may be one too many for a single group. Then another one has to take the column.
      return InvokeResult::Ready;
    }
    lock.lock();
    encoder.column_index.reset();  // From here on GiveBack() may take its memory.
    --working_;
    group.done[column] = std::move(result);
    // The context that writes can wait for this column. After a refusal others can wait for the place of this encoder, which may
    // be one too many for the column that is left.
    const bool wake = tight_ || (&group == &groups_[front_] && column == next_write_);
    lock.unlock();
    if (wake) query.Wake();
    return InvokeResult::Ready;
  }
  InvokeResult Write(QueryState& query, std::size_t index) override {
    if (written_) return InvokeResult::Finished;
    // All columns that are ready go to the file together, in their order.
    std::array<std::shared_ptr<Chunk>, 32> chunks;
    size_t taken = 0;
    bool work = false;  // Whether the encoder or the row group that this frees has something to do.
    {
      std::lock_guard lock(mutex_);
      if (footer_ready_) {
        chunks[taken++] = TakeChunk(encoders_[0], true);
      } else while (sealed_ && taken < chunks.size()) {
        const auto found = std::move(groups_[front_].done[next_write_]);
        if (!found) break;
        auto& chunk = chunks[taken++];
        ColumnSummary summary{offset_, static_cast<int64_t>(found->chunk_size),
                                    found->uncompressed, found->encodings, found->dictionary_bytes, found->null_count,
                                    found->byte_array_data_bytes,
                                    {}, found->nan_count};
        summary.level_count = found->level_count;
        if (found->dictionary_bytes && found->coded_pages == found->pages.size()) summary.coded_pages = static_cast<int32_t>(found->coded_pages);
        const auto type = layout_.leaves[next_write_].type;
        summary.bounds = found->chunk_bounds;
        summary.bounds.start = bounds_.size();
        // When a chunk carries an optional Bloom filter, prepare mandatory metadata/chunk
        // allocations before committing state so the filter can be dropped on ResourceLimit.
        // Without a filter, take the direct path with unchanged allocation sequence.
        if (found->bloom.total_size()) {
          ByteBuffer indexes(resource_.get());
          for (;;) {
            try {
              indexes = ByteBuffer(resource_.get());
              summary.locations_size = summary.bounds_size = 0;
              AppendIndexes(indexes, type, found->pages, found->bounds, found->column_index_usable && !found->nan_count, summary);
              ReserveMore(bounds_, found->chunk_bound_bytes.size());
              ReserveMore(summaries_, 1);
              if (next_write_ + 1 == layout_.leaves.size()) ReserveMore(group_rows_, 1);
              chunk = TakeChunk(*found, false);
              break;
            } catch (const EngineError& error) {
              if (error.code() != ErrorCode::ResourceLimit || !found->bloom.total_size()) throw;
              found->bloom.Release();
              found->bloom.omitted = true;
            }
          }
          bounds_.append(found->chunk_bound_bytes);
          chunk->indexes = std::move(indexes);
        } else {
          ReserveMore(bounds_, found->chunk_bound_bytes.size());
          ReserveMore(summaries_, 1);
          bounds_.append(found->chunk_bound_bytes);
          chunk = TakeChunk(*found, false);
          AppendIndexes(chunk->indexes, type, found->pages, found->bounds, found->column_index_usable && !found->nan_count, summary);
        }
        if (found->bloom.omitted) {
          ++bloom_filters_omitted_;
          if (auto* op = ProfileScope::Current()) ProfileSlot::Add(op->op.bloom_filters_omitted, 1);
        } else if (const size_t bloom_size = found->bloom.total_size()) {
          if (bloom_size > INT32_MAX || bloom_size > uint64_t(INT64_MAX - bloom_bytes_) ||
              bloom_bytes_ + static_cast<int64_t>(bloom_size) > INT64_MAX - offset_ - index_bytes_)
            throw EngineError(ErrorCode::ResourceLimit, "Parquet Bloom filters exceed format limit");
          summary.bloom_length = static_cast<int32_t>(bloom_size);
          bloom_bytes_ += static_cast<int64_t>(bloom_size);
          chunk->bloom = std::move(found->bloom);
        }
        if (chunk->indexes.size() > uint64_t(INT64_MAX - index_bytes_) ||
            index_bytes_ + static_cast<int64_t>(chunk->indexes.size()) > INT64_MAX - offset_ - bloom_bytes_)
          throw EngineError(ErrorCode::ResourceLimit, "Parquet indexes exceed format limit");
        index_bytes_ += chunk->indexes.size();
        // A grant too small for overlapping groups must also retire the
        // previous I/O buffers before starting another column.
        wait_for_chunk_ = encoders_.size() == 1 && budget_->limit < EncoderAllowance(schema_, options_, bloom_.get());
        summaries_.push_back(std::move(summary));
        if (++next_write_ == layout_.leaves.size()) {
          auto& group = groups_[front_];
          if (auto* op = ProfileScope::Current()) {
            chunk->group_start = group.profile_start;
            chunk->group_rows = group.rows;
            op->Output(group.rows);
            ProfileSlot::Add(op->op.row_groups_total, 1);
          }
          group_rows_.push_back(group.rows);
          chunk->rows.swap(group.slices);
          group.rows = group.bytes = group.claimed = next_write_ = 0;
          --sealed_;
          front_ = (front_ + 1) % groups_.size();
          work = true;
          // One moment without memory must not slow down the rest of a long file.
          if (tight_ && ++calm_groups_ == calm_for_) {
            tight_ = false;
            allowed_ = encoders_.size();
          }
        }
      }
      for (size_t i = 0; i < sealed_; ++i) work |= groups_[(front_ + i) % groups_.size()].HasColumn();
      if (!taken) return InvokeResult::Waiting;
      writing_ = true;
    }
    // The next columns can need the memory of these batches.
    for (auto& chunk : std::span(chunks).first(taken)) std::pmr::vector<Slice>(resource_.get()).swap(chunk->rows);
    const bool last = chunks[0]->final;
    auto write = [this, chunks = std::move(chunks), &query]() mutable {
      if (!started_) { file_->Write(std::as_bytes(std::span("PAR1", 4))); started_ = true; }
      for (auto& chunk : chunks) {
        if (!chunk) break;
        if (chunk->final) {
          if (bloom_spool_) bloom_spool_->CopyTo(*file_);
          spool_.CopyTo(*file_);
        } else {
          if (chunk->bloom.header_size) {
            bloom_spool_->Append({chunk->bloom.header.data(), chunk->bloom.header_size});
            bloom_spool_->Append(std::as_bytes(std::span(chunk->bloom.bitset)));
          }
          spool_.Append(chunk->indexes.view());
        }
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
      }
      std::unique_lock lock(mutex_);
      writing_ = false;
      const bool finished = written_;
      const bool wake = !finished && std::exchange(wait_for_chunk_, false);
      lock.unlock();
      // Once the file is in place, end the query without scheduling work that could allocate and fail.
      if (finished) query.FinishOutput();
      else if (wake) query.Wake();
    };
    // A context can still be at work on rows that a LIMIT cut off. The file must not appear before that has ended.
    if (last) query.StartPublish(index, std::move(write));
    else query.StartIO(index, std::move(write));
    if (work) query.Wake();
    return InvokeResult::Waiting;
  }
  void RequestCancel() noexcept override { cancelled_ = true; file_->RequestCancel(); }
 private:
  struct Chunk {
    uint64_t group_start = 0, group_rows = 0;
    std::pmr::vector<ByteBuffer> bytes;
    ByteBuffer indexes;
    EncodedBloom bloom;
    std::pmr::vector<Slice> rows;  // Of its group, if it is the last column.
    bool final;
    Chunk(std::pmr::vector<ByteBuffer> value, bool last, std::pmr::memory_resource* resource)
        : bytes(std::move(value)), indexes(resource), bloom(resource), rows(resource), final(last) {}
  };
  bool writing_ = false;  // Whether columns are on their way to the file.
  bool wait_for_chunk_ = false;
  int64_t index_bytes_ = 0;
  int64_t bloom_bytes_ = 0;
  uint64_t bloom_filters_omitted_ = 0;
  struct Group {
    uint64_t profile_start = 0;
    Group(std::pmr::memory_resource* resource, size_t columns) : slices(resource), again(resource), done(columns, resource) { again.reserve(columns); }
    bool HasColumn() const { return claimed < done.size() || !again.empty(); }
    // The next column that nobody encodes or has encoded.
    std::optional<size_t> Claim() {
      if (again.empty()) return claimed < done.size() ? std::optional(claimed++) : std::nullopt;
      // The first one, which can be the next to go to the file.
      const auto first = std::ranges::min_element(again);
      std::swap(*first, again.back());
      const auto column = again.back();
      again.pop_back();
      return column;
    }
    // Drops the columns that are finished. Somebody has to make them again.
    bool Forget() {
      bool any = false;
      for (size_t c = 0; c < done.size(); ++c)
        if (std::exchange(done[c], nullptr)) again.push_back(uint32_t(c)), any = true;
      return any;
    }
    std::pmr::vector<Slice> slices;
    uint64_t rows = 0, bytes = 0;
    size_t claimed = 0;
    std::pmr::vector<uint32_t> again;                       // The columns that somebody has given back.
    std::pmr::vector<std::shared_ptr<EncodedColumn>> done;  // Those that nobody has written yet.
  };
  size_t EncoderCount(size_t preparations) const {
    std::lock_guard lock(budget_->ledger->mutex);
    const auto remaining = budget_->reservation - budget_->Used();
    const auto affordable = remaining / EncoderAllowance(schema_, options_, bloom_.get());
    // Together they may take a third of it.
    if (affordable / 3 > layout_.leaves.size()) return std::min<uint64_t>(affordable / 3, preparations);
    // Columns in one group can still encode in parallel at an intermediate grant.
    return std::clamp<uint64_t>(affordable, 1, std::min(preparations, layout_.leaves.size()));
  }
  uint64_t SliceBytes(const Batch& batch, uint64_t begin, uint64_t count) const {
    if (!count) return 0;
    uint64_t bytes = 0;
    for (size_t i = 0; i < schema_.fields.size(); ++i) {
      const auto type = schema_.fields[i].type;
      const auto& column = Columns(batch)[i];
      if (type.is_nested()) {
        bytes += ColumnRangeBytes(type, column, begin, count);
      } else if (type.has_byte_offsets()) {
        const auto first = column.offset + begin;
        bytes += StringOffset(column, first + count) - StringOffset(column, first) + count * sizeof(int32_t);
      } else {
        bytes += count * FixedPayloadWidth(type);
      }
    }
    return bytes;
  }
  // With the lock held. Whether the rows of one more group fit beside those that are here. All of them can need their bytes
  // six times: the rows, the encoded columns in buffers that grow, and what the encoders make of a page on the way. The stages
  // below go on meanwhile. They can take as much again as they once did, and also twice that. What the footer will say of the
  // groups in the file stays here, and when it grows, the old and the new place are there at once.
  bool HasRoomForGroup() {
    uint64_t bytes = most_bytes_;
    for (size_t i = 0; i < sealed_; ++i) bytes += groups_[(front_ + i) % groups_.size()].bytes;
    const auto used = budget_->Used(), all = used + budget_->Room(), own = resource_->live() + bytes - most_bytes_ + groups_[(front_ + sealed_) % groups_.size()].bytes;
    const auto below = used - std::min(used, own);
    most_below_ = std::max(most_below_, below);
    WorkingBound need(all);
    need.Add(bytes, 6);
    need.Add(encoders_.size(), EncoderAllowance(schema_, options_, bloom_.get()));
    if (bloom_) {
      uint64_t queued_bloom = 0;
      for (size_t i = 0; i < sealed_; ++i)
        for (const auto& d : groups_[(front_ + i) % groups_.size()].done)
          if (d) queued_bloom += d->bloom.bitset.capacity();
      need.Add(queued_bloom);
      need.Add(bloom_->selected_count, MaxBloomBitset(options_, bloom_.get()));
    }
    need.Add(2 * most_below_);
    need.Add(3 * (summaries_.capacity() * sizeof(ColumnSummary) + bounds_.capacity() + group_rows_.capacity() * sizeof(int64_t)));
    need.Add(budget_->will_need.load(std::memory_order_relaxed));
    return need.bytes() < all;
  }
  // Under a single lock: if anything can be shed (concurrent work, idle buffers, or queued done
  // columns), shed it and return true to retry. Otherwise omit only this column's Bloom filter
  // in-place (preserving its already-encoded pages) and return false.
  bool ShedOrOmitBloom(ColumnEncoder& encoder) {
    std::lock_guard lock(mutex_);
    const auto held = resource_->live();
    for (auto& other : encoders_) if (!other.column_index) other.Release();
    const bool freed_idle = resource_->live() < held;
    const bool alone = tight_ && allowed_ == 1;
    const bool can_shed_concurrent = (!alone && encoders_.size() > 1) || working_ > 1 || writing_;
    bool has_done = false;
    for (size_t i = alone ? 0 : 1; i < sealed_; ++i)
      for (const auto& d : groups_[(front_ + i) % groups_.size()].done)
        if (d) has_done = true;
    if (!can_shed_concurrent && !has_done && !freed_idle) {
      encoder.bloom.Release();
      encoder.bloom.omitted = true;
      return false;
    }
    if (!can_shed_concurrent && !has_done && freed_idle) {
      encoder.bloom.Release();
      encoder.ResetBloomProgress();
      return true;
    }
    GiveBackLocked(encoder);
    return true;
  }
  // After a request was refused. The encoder gives back what it has, and so do those without a column and the finished columns of
  // all groups but the oldest. Then there is one group at a time, with fewer encoders, until enough of them went well. If there
  // was only one encoder, the oldest group gives its columns back as well. And what goes to the file now gives its memory back
  // soon, so all wait for that. False if there is nothing of all this.
  bool GiveBack(ColumnEncoder& encoder) {
    std::lock_guard lock(mutex_);
    return GiveBackLocked(encoder);
  }
  bool GiveBackLocked(ColumnEncoder& encoder) {
    groups_[encoder.group_slot].again.push_back(uint32_t(*encoder.column_index));
    encoder.Release();
    const auto held = resource_->live();
    for (auto& other : encoders_) if (!other.column_index) other.Release();
    --working_;
    const bool alone = tight_ && allowed_ == 1;
    if (!std::exchange(tight_, true)) calm_for_ *= 2;
    calm_groups_ = 0;
    allowed_ = std::clamp<size_t>(working_, 1, allowed_);
    bool any = !alone || working_ || writing_ || resource_->live() < held;
    wait_for_chunk_ |= writing_;
    for (size_t i = alone ? 0 : 1; i < sealed_; ++i) any |= groups_[(front_ + i) % groups_.size()].Forget();
    return any;
  }
  // Before the file is finished: whatever fails later could not take that back.
  void Describe(size_t footer_size) {
    auto& info = *footer_->info;
    for (const auto rows : group_rows_) info.rows += rows;
    info.bytes = uint64_t(offset_) + bloom_bytes_ + index_bytes_ + footer_size;
    info.footer_bytes = footer_size - 8;  // Its length and the magic number.
    info.bloom_filters_omitted = bloom_filters_omitted_;
    info.columns = DescribeColumns(schema_, group_rows_, summaries_, bounds_, footer_->field_ids);
  }
  std::shared_ptr<Chunk> TakeChunk(EncodedColumn& encoder, bool final) {
    if (bloom_bytes_ > INT64_MAX - offset_ || index_bytes_ > INT64_MAX - offset_ - bloom_bytes_ ||
        encoder.chunk_size > uint64_t(INT64_MAX - offset_ - bloom_bytes_ - index_bytes_))
      throw EngineError(ErrorCode::ResourceLimit, "Parquet file exceeds format size limit");
    auto result = std::allocate_shared<Chunk>(ResourceAllocator<Chunk>(resource_), std::move(encoder.chunk), final, resource_.get());
    offset_ += encoder.chunk_size;
    return result;
  }
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<BudgetState> budget_;
  Schema schema_;
  ParquetSchema layout_;
  std::shared_ptr<WriteFile> file_;
  EncodingOptions options_;
  std::shared_ptr<const FooterOptions> footer_;
  std::shared_ptr<const BloomWriteConfig> bloom_;
  std::pmr::vector<Group> groups_;  // A ring. The oldest one is at front_, then come the others that are full, and the one that is filled.
  std::pmr::vector<int64_t> group_rows_;
  std::pmr::vector<ColumnSummary> summaries_;
  std::pmr::string bounds_;
  IndexSpool spool_;
  std::optional<IndexSpool> bloom_spool_;
  std::pmr::vector<ColumnEncoder> encoders_;
  std::optional<Batch> carry_;
  uint64_t carry_offset_ = 0;
  std::size_t front_ = 0, sealed_ = 0, next_write_ = 0;
  std::size_t working_ = 0, allowed_ = 1;  // How many encoders have a column, and how many may.
  bool tight_ = false;                     // Whether a request was refused, and not enough groups have gone well since.
  // The groups since the last refusal, and how many it takes to end `tight_`: 16 at first, and each time twice as many.
  std::size_t calm_groups_ = 0, calm_for_ = 8;
  uint64_t most_bytes_ = 0, most_below_ = 0;  // Of a group, and of the stages below.
  int64_t offset_ = 4;
  bool preparing_footer_ = false;
  bool eof_ = false, footer_ready_ = false, started_ = false, written_ = false;
  std::atomic<bool> cancelled_{false};
  std::mutex mutex_;
};
}

std::atomic<uint64_t>& PageBytes() {
  static std::atomic<uint64_t> bytes{16 << 20};
  return bytes;
}

namespace {
// How many columns of a file one of a query becomes.
size_t FileColumns(const Type& type) {
  CheckStack();
  if (!type.is_nested()) return 1;
  size_t columns = 0;
  for (const auto& field : type.fields()) columns += FileColumns(field.type);
  return columns;
}
}  // namespace

SinkExecution StartWrite(const Query& query, std::shared_ptr<WriteFile> file,
                         ParquetWriteOptions options, ExecutionOptions execution, std::shared_ptr<ParquetFileInfo> info,
                         std::function<void(QueryBudget&)> before_step,
                         std::shared_ptr<std::pmr::memory_resource> upstream) {
  const auto& schema = QueryAccess::OutputSchema(query);
  const auto check = [](const char* name, uint32_t rows, uint32_t most) {
    if (!rows || rows > most) throw EngineError(ErrorCode::Invalid, std::string(name) + " must be between 1 and " + std::to_string(most));
  };
  check("row_group_rows", options.row_group_rows, INT32_MAX);
  check("page_rows", options.page_rows, INT32_MAX / 17);
  if (options.page_rows > options.row_group_rows)
    throw EngineError(ErrorCode::Invalid, "a row group of " + std::to_string(options.row_group_rows) + " rows (row_group_rows) cannot hold a page of " +
                                              std::to_string(options.page_rows) + " (page_rows); set page_rows to at most " + std::to_string(options.row_group_rows));
  if (!file || schema.fields.empty() || schema.fields.size() >= INT32_MAX ||
      (options.compression != ParquetCompression::Zstd && options.compression != ParquetCompression::Snappy &&
       options.compression != ParquetCompression::Lz4Raw && options.compression != ParquetCompression::Gzip &&
       options.compression != ParquetCompression::Uncompressed))
    throw EngineError(ErrorCode::Invalid, "invalid Parquet writer options or schema");
  if (options.compression_level)
    if (auto wrong = WrongParquetLevel(options.compression, *options.compression_level); !wrong.empty())
      throw EngineError(ErrorCode::Invalid, std::move(wrong));
  CheckFieldIds(schema, options.field_ids);
  auto bloom_cfg = BuildBloomConfig(schema, options);
  std::shared_ptr<const BloomWriteConfig> bloom;
  if (bloom_cfg.enabled()) bloom = std::make_shared<const BloomWriteConfig>(std::move(bloom_cfg));
  constexpr const char* codecs[] = {"uncompressed", "zstd", "snappy", "lz4_raw", "gzip"};
  auto footer = std::make_shared<const FooterOptions>(FooterOptions{std::move(options.field_ids), std::move(info)});
  const EncodingOptions encoding{options.compression, options.row_group_rows, options.page_rows, options.compression_level.value_or(1)};
  const bool calls_application = file->CallsApplication();
  size_t columns = 0;
  for (const auto& field : schema.fields) columns += FileColumns(field.type);
  auto backing = upstream ? std::move(upstream) : NewDeleteResource();
  return QueryAccess::StartSink(query, [file = std::move(file), encoding, footer = std::move(footer), bloom,
                                        backing = std::move(backing)](const Schema& schema, std::shared_ptr<QueryBudget> budget, std::size_t preparations) {
    auto resource = std::make_shared<BudgetResource>(budget, backing);
    return std::allocate_shared<Writer>(ResourceAllocator<Writer>(resource), resource, budget->state(), schema, file, encoding, preparations, footer, bloom);
  }, schema.fields.size(), execution, {uint64_t(options.row_group_rows) * 2, "ParquetWrite", codecs[static_cast<size_t>(options.compression)], calls_application, EncoderAllowance(schema, encoding, bloom.get()),
      options.row_group_rows, columns, std::move(before_step)});
}
}  // namespace quixote::detail::parquet_write

namespace quixote {
void WriteParquet(const Query& query, const std::string& path, ParquetWriteOptions options, ExecutionOptions execution) {
  using namespace detail::parquet_write;
  execution.profile = false;
  std::function<bool()> cancelled;
  if (detail::CancelSource::HasSource(execution.cancel))
    cancelled = [token = execution.cancel] { return token.cancelled(); };
  StartWrite(query, OpenWriteFile(path, options.overwrite, std::move(cancelled)), options, execution).Finish();
}
QueryProfile WriteParquetWithProfile(const Query& query, const std::string& path,
                                     ParquetWriteOptions options, ExecutionOptions execution) {
  using namespace detail::parquet_write;
  execution.profile = true;
  std::function<bool()> cancelled;
  if (detail::CancelSource::HasSource(execution.cancel))
    cancelled = [token = execution.cancel] { return token.cancelled(); };
  return StartWrite(query, OpenWriteFile(path, options.overwrite, std::move(cancelled)), options, execution).Finish().value();
}
}  // namespace quixote
