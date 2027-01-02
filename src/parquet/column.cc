// SPDX-License-Identifier: Apache-2.0
#include "profile.h"
// Flat level/dictionary initialization adapted from Apache Arrow column_reader.cc,
// pin 9b34c4a6a8856212b885f6a1e934795af04f3192. See docs/provenance.md.
#include "column.h"
#include "nested_reader.h"
#include "split_streams.h"
#include "kernels.h"
#include "utf8.h"
#include "utf8_check.h"
#include "simd_filter.h"
#include "kernels.h"
#if defined(QUIXOTE_HAS_RLE_AVX2)
#include "rle_avx2.h"
#endif
#include "../task_trace.h"
#include "decimal.h"
#include "vendor/parquet/parquet_types.h"
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <cmath>
#include <cstring>
#include <utility>
#include "quixote/error.h"

namespace quixote::detail::parquet_scan {
namespace {
namespace format = parquet_format;
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }
uint32_t PlainLength(const uint8_t* data) {
  uint32_t size;
  std::memcpy(&size, data, 4);
  if constexpr (std::endian::native == std::endian::big) size = __builtin_bswap32(size);
  return size;
}

inline std::string_view TakePlainString(std::span<const uint8_t>& data) {
  if (data.size() < 4) Invalid("invalid PLAIN string length");
  const auto size = PlainLength(data.data());
  if (size > data.size() - 4) Invalid("truncated PLAIN string");
  std::string_view value(reinterpret_cast<const char*>(data.data() + 4), size);
  data = data.subspan(4 + size);
  return value;
}

// The first pass records checked length-prefix positions in the output
// offsets. Replace them with byte offsets as we copy. A negative position
// skips a null row or a dictionary entry rejected by a predicate.
template<class Offset>
Column CopyPlainStrings(const std::shared_ptr<QueryBudget>& budget, const uint8_t* input,
                        MutableBuffer offsets, size_t rows, size_t bytes, bool nullable) {
  auto values = MutableBuffer::Allocate(budget, bytes);
  auto* ends = reinterpret_cast<Offset*>(offsets.data());
  auto* out = values.data();
  MutableBuffer validity;
  if (nullable) {
    validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
  }
  auto* valid = validity.data();
  Offset written = 0;
  for (size_t i = 0; i < rows; ++i) {
    const auto start = ends[i];
    ends[i] = written;
    if (start < 0) continue;
    if (valid) valid[i / 8] |= std::byte(1U << (i % 8));
    const auto length = PlainLength(input + start);
    if (length) std::memcpy(out + written, input + start + 4, length);
    written += length;
  }
  ends[rows] = written;
  return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0,
          std::move(offsets).Freeze(), sizeof(Offset)};
}

// Dictionary entries and dense PLAIN rows both have a four-byte length
// between values. The output offsets also locate the input for the copy.
Column DecodeDenseStrings(const std::shared_ptr<QueryBudget>& budget,
                          std::span<const uint8_t>& data, size_t rows, bool last) {
  if (rows > data.size() / 4) Invalid("invalid PLAIN string count");
  const auto* input = data.data();
  auto offsets = MutableBuffer::Allocate(budget, (rows + 1) * sizeof(int32_t));
  auto* ends = reinterpret_cast<int32_t*>(offsets.data());
  ends[0] = 0;
  for (size_t i = 0; i < rows; ++i) {
    // The entire uncompressed page already fits in an int32_t.
    ends[i + 1] = ends[i] + static_cast<int32_t>(TakePlainString(data).size());
  }
  if (last && !data.empty()) Invalid("trailing PLAIN string data");
  auto bytes = MutableBuffer::Allocate(budget, ends[rows]);
  auto* out = bytes.data();
  for (size_t i = 0; i < rows; ++i) {
    const auto length = ends[i + 1] - ends[i];
    if (length) std::memcpy(out + ends[i], input + 4 * (i + 1) + ends[i], length);
  }
  return {std::move(bytes).Freeze(), {}, 0, 0, std::move(offsets).Freeze()};
}

// Search up to 64 adjacent values together. Each follows a header of the given
// size: a PLAIN value has a four-byte length and a delta-length value has none.
// Offsets point at the headers and the view ends at the last value. Always
// resume at a value boundary so a hit in a header, or across two values, cannot
// hide a real match in the next value.
uint64_t LiteralMask(std::string_view page, std::span<const uint32_t> offsets,
                     const StringPredicate& predicate, uint32_t header) {
  const auto needle = predicate.literals.first;
  uint64_t word = 0;
  size_t row = 0;
  while (row < offsets.size()) {
    const auto begin = offsets[row] + header;
    const auto pos = predicate.search(page.substr(begin), needle);
    if (pos == page.npos) break;
    const auto hit = begin + pos;
    while (row + 1 < offsets.size() && offsets[row + 1] <= hit) ++row;
    if (hit < offsets[row] + header) continue;
    const auto end = row + 1 < offsets.size() ? offsets[row + 1] : page.size();
    if (hit + needle.size() <= end) word |= uint64_t{1} << row;
    ++row;
  }
  if (!predicate.literals.recheck.empty() && HasOtherCaseOfAscii(page.substr(offsets.front()))) {
    for (row = 0; row < offsets.size(); ++row) {
      const auto begin = offsets[row] + header;
      const auto end = row + 1 < offsets.size() ? offsets[row + 1] : page.size();
      word |= uint64_t{predicate.literals.MatchesIgnoringCase(page.substr(begin, end - begin), predicate.search)} << row;
    }
  }
  return predicate.negate ? ~word & (UINT64_MAX >> (64 - offsets.size())) : word;
}

template <class T>
T ByteSwap(T value) {
  if constexpr (sizeof(T) == 2) return __builtin_bswap16(value);
  else if constexpr (sizeof(T) == 4) return __builtin_bswap32(value);
  else return __builtin_bswap64(value);
}

// Choose physical decoding once per batch, including selected hydration. Page
// leases may be unaligned and FIXED_LEN_BYTE_ARRAY values are signed big-endian.
template <class Word, class Fn>
void VisitDecoder(ValueEncoding encoding, Fn&& fn) {
  if (encoding.big_endian) {
    // More than half a word: the first and the last half of one, which overlap and agree where they do.
    using Half = std::conditional_t<sizeof(Word) == 4, uint16_t, std::conditional_t<sizeof(Word) == 8, uint32_t, uint64_t>>;
    if (encoding.bytes >= sizeof(Half)) {
      fn([last = encoding.bytes - sizeof(Half)](const std::byte* data) {
        const auto half = [](const std::byte* at) {
          Half value;
          std::memcpy(&value, at, sizeof(value));
          if constexpr (std::endian::native == std::endian::little) value = ByteSwap(value);
          return value;
        };
        const Word high = static_cast<std::make_signed_t<Half>>(half(data));
        return static_cast<Word>(high * (Word{1} << (8 * last)) | static_cast<Word>(half(data + last)));
      });
      return;
    }
    fn([width = encoding.bytes](const std::byte* data) {
      using Unsigned = std::conditional_t<sizeof(Word) == 4, uint32_t,
                       std::conditional_t<sizeof(Word) == 8, uint64_t, UInt128>>;
      Unsigned value = (uint8_t(data[0]) & 128) ? ~Unsigned{0} : 0;
      for (uint8_t i = 0; i < width; ++i) value = (value << 8) | uint8_t(data[i]);
      return std::bit_cast<Word>(value);
    });
  } else {
    fn([](const std::byte* data) {
      Word value;
      std::memcpy(&value, data, sizeof(value));
      if constexpr (std::endian::native == std::endian::big) {
        if constexpr (sizeof(Word) == 4) value = __builtin_bswap32(value);
        else if constexpr (sizeof(Word) == 8) value = __builtin_bswap64(value);
      }
      return value;
    });
  }
}
}

void ZstdDecoder::Begin(std::span<const std::byte> input, std::span<std::byte> output) {
  input_ = input; output_ = output;
  input_position_ = output_position_ = 0;
  next_frame_ = true;
  pending_ = true;
}

bool ZstdDecoder::Advance(std::size_t& available_bytes) {
  QUIXOTE_TRACE(task_trace::ZstdScope decoding;)
  while (available_bytes) {
    if (!workspace_.size()) {
      workspace_ = MutableBuffer::Allocate(budget_, ZSTD_estimateDCtxSize());
      if (!ZSTD_initStaticDCtx(workspace_.data(), workspace_.size()))
        throw EngineError(ErrorCode::Internal, "could not initialize Zstd decoder workspace");
    }
    auto* context = reinterpret_cast<ZSTD_DCtx*>(workspace_.data());
    if (next_frame_) {
      const auto status = ZSTD_decompressBegin(context);
      if (ZSTD_isError(status)) Invalid(ZSTD_getErrorName(status));
      next_frame_ = false;
    }
    const auto needed = ZSTD_nextSrcSizeToDecompress(context);
    if (!needed || needed > input_.size() - input_position_) Invalid("truncated Zstd page");
    auto* output = output_.data();
    if (output_position_) output += output_position_;
    const auto size = ZSTD_decompressContinue(context, output, output_.size() - output_position_,
                                            input_.data() + input_position_, needed);
    if (ZSTD_isError(size)) Invalid(ZSTD_getErrorName(size));
    input_position_ += needed; output_position_ += size;
    available_bytes -= std::min(available_bytes, std::max(needed, size));
    if (!ZSTD_nextSrcSizeToDecompress(context)) {
      if (input_position_ == input_.size()) {
        if (output_position_ != output_.size()) Invalid("Parquet page decompressed to an unexpected size");
        pending_ = false;
        return true;
      }
      next_frame_ = true;
    }
  }
  return false;
}

void DecodedPages::Save(int64_t offset, const Page& page, const Buffer& decoded) {
  // Borrow an ordinary page-sized read. A small slice of a larger read-ahead
  // window gets an exact copy so it cannot retain that entire allocation.
  const bool borrow = page.backing_bytes && page.backing_bytes - page.data.size() <= PageInput::kLookahead;
  const auto bytes = (borrow ? page.backing_bytes : page.data.size()) + decoded.size() + sizeof(Entry);
  std::lock_guard lock(mutex_);
  if (bytes > limit_ - bytes_ || pages_.contains(offset)) return;
  try {
    auto compressed = borrow ? page.data : Buffer::Copy(budget_, {page.data.data(), page.data.size()});
    pages_.emplace(offset, Entry{std::move(compressed), decoded, page.definition_bytes + page.repetition_bytes});
    bytes_ += bytes;
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
}

Buffer DecodedPages::Take(int64_t offset, const Page& page) {
  Entry saved;
  {
    std::lock_guard lock(mutex_);
    auto entry = pages_.extract(offset);
    if (entry.empty()) return {};
    saved = std::move(entry.mapped());
  }
  if (saved.decoded.size() != size_t(page.uncompressed_size) ||
      saved.prefix != page.definition_bytes + page.repetition_bytes ||
      saved.compressed.size() != page.data.size() ||
      std::memcmp(saved.compressed.data(), page.data.data(), page.data.size())) return {};
  return std::move(saved.decoded);
}

ColumnReader::ColumnReader(std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder,
    Type type, int16_t definition, int64_t rows,
    Codec codec, ValueEncoding encoding, DecodedPages* pages, bool save_pages)
    : budget_(std::move(budget)), decoder_(decoder), pages_(pages), save_pages_(save_pages), codec_(codec), type_(type), physical_(encoding), encoding_(encoding), dictionary_encoding_(encoding), rows_left_(rows),
      definition_(definition), nullable_(definition != 0) {
  if (type.is_nested()) return;
  if (type == Type::Boolean && encoding.bytes == 1) return;
  if (type.has_byte_offsets() && !encoding.bytes) return;
  if ((!type.integer_bits() && !type.is_floating() && type != Type::Date32 && !type.has_unit() &&
       type.id() != TypeId::Decimal128) ||
      !encoding.bytes || encoding.bytes > 16 ||
      (!encoding.big_endian && encoding.bytes != 4 && encoding.bytes != 8 && !(encoding.decimals && encoding.bytes == sizeof(Int128))))
    throw EngineError(ErrorCode::Type, "unsupported Parquet column type");
}

bool ColumnReader::AdvanceDecoder(size_t& quantum) {
  if (codec_ == Codec::Gzip) return gzip_->Advance(quantum);
  if (codec_ == Codec::Brotli) return brotli_->Advance(quantum);
  if (codec_ == Codec::Zstd) return decoder_.Advance(quantum);
  return block_decoder_.Advance(quantum);
}

bool ColumnReader::owns_decoder() const {
  return assembled_ ? assembled_->owns_decoder()
                    : decoding_ && (codec_ == Codec::Zstd || codec_ == Codec::Brotli);
}

bool ColumnReader::decoding() const { return assembled_ ? assembled_->computing() : decoding_; }

bool ColumnReader::Prepare(PageInput& input, std::size_t& decode_bytes, uint64_t skip_rows) {
  if (constant()) {
    page_left_ = std::min<int64_t>(INT32_MAX, rows_left_);
    return true;
  }
  if (assembled_) {
    if (page_left_ || !rows_left_) return true;
    if (!assembled_->Prepare(input, decode_bytes, skip_rows)) return false;
    page_left_ = static_cast<int32_t>(assembled_->rows());
    skipped_page_ = assembled_->skipped();
    nested_offset_ = 0;
    return true;
  }
  while (!page_left_ && !(page_levels_ && page_levels_->taken)) {
    if (page_levels_ && seen_data_) {
      // All events of a page can lack a value. Then nothing reads the page.
      if (!dropped_) CheckPageEnd();
      if (!rows_left_) return true;
    }
    if (decoding_) {
      if (page_levels_ && page_levels_->to_pass && LookAtStart()) continue;
      if (!AdvanceDecoder(decode_bytes)) return false;
      FinishDecoded();
      continue;
    }
    page_ = {};
    plain_ = nullptr;
    borrowed_ = false;
    if (!input.Prepare(skip_rows + prefix_, entries_rejected_)) return false;
    page_offset_ = input.page_offset();
    auto page = input.Take();
    if (page.type == format::PageType::DICTIONARY_PAGE && page.skipped) {
      CheckDictionary(page);
      late_dictionary_ = true;
      continue;
    }
    skipped_page_ = page.skipped;
    rejected_page_ = entries_rejected_ && page.skipped &&
        (page.encoding == format::Encoding::RLE_DICTIONARY || page.encoding == format::Encoding::PLAIN_DICTIONARY);
    if (auto* op = ProfileScope::Current(); op && !prefix_ && !made_up_ &&
        (page.skipped || page.type == format::PageType::DATA_PAGE || page.type == format::PageType::DATA_PAGE_V2)) {
      ProfileSlot::Add(op->op.pages_total, 1);
      if (page.skipped) ProfileSlot::Add(op->op.pages_pruned, 1);
    }
    if (skipped_page_) {
      if (page.num_values > rows_left_) Invalid("Parquet page exceeds its declared row count");
      seen_data_ = true;
      if (page_levels_) {
        rows_left_ -= page.num_values;
        dropped_ = true;
        page_levels_->whole_rows = true;
        page_levels_->Pass(page.num_rows, false);
      } else {
        page_left_ = page.num_values;
      }
    } else LoadPage(std::move(page));
  }
  return true;
}

bool ColumnReader::InPackedPage() const { return decoding_ && encoded_.type != format::PageType::DICTIONARY_PAGE; }

size_t ColumnReader::Unpacked() const {
  // The levels of a V2 page are not packed with the values.
  const bool v2 = encoded_.type == format::PageType::DATA_PAGE_V2;
  const size_t apart = v2 ? size_t(encoded_.repetition_bytes) + size_t(encoded_.definition_bytes) : 0;
  return codec_ == Codec::Gzip ? apart + gzip_->produced() : codec_ == Codec::Zstd ? apart + decoder_.produced()
       : codec_ == Codec::Brotli ? decoded_.size() - brotli_->left() : apart + block_decoder_.produced();
}

bool ColumnReader::Unpack(size_t end) {
  bool done = false;
  for (end = std::min(end, decoded_.size()); !done && Unpacked() < end;) {
    size_t quantum = end - Unpacked();
    done = AdvanceDecoder(quantum);
  }
  return done;
}

bool ColumnReader::LookAtStart() {
  if (std::exchange(looked_, true) || encoded_.type == format::PageType::DICTIONARY_PAGE) return false;
  const std::span bytes(reinterpret_cast<const uint8_t*>(decoded_.data()), decoded_.size());
  size_t levels = encoded_.repetition_bytes;
  bool all = false;
  if (encoded_.type != format::PageType::DATA_PAGE_V2) {
    uint32_t length = 0;
    levels = sizeof(length);
    if (bytes.size() < levels) return false;
    all = Unpack(levels);
    std::memcpy(&length, bytes.data(), sizeof(length));
    levels = std::min(levels + length, bytes.size());
    all = Unpack(levels) || all;
  }
  if (!PassPage(encoded_, bytes.first(levels))) {
    if (all) FinishDecoded();
    return all;
  }
  decoding_ = looked_ = false;
  decoded_ = {};
  encoded_ = {};
  return true;
}

bool ColumnReader::PassPage(const Page& page, std::span<const uint8_t> start) {
  if (!page_levels_->max_rep) return false;
  if (page.type != format::PageType::DATA_PAGE_V2) {
    // Whoever reads all of the page finds out what is wrong with it.
    uint32_t length = 0;
    if (page.repetition_encoding != format::Encoding::RLE || start.size() < sizeof(length)) return false;
    std::memcpy(&length, start.data(), sizeof(length));
    if (length > start.size() - sizeof(length)) return false;
    start = start.subspan(sizeof(length), length);
  }
  const auto [rows, within] = page_levels_->CountRows(page, start);
  if (rows > page_levels_->to_pass) return false;
  page_levels_->whole_rows = page.type == format::PageType::DATA_PAGE_V2 && page.num_rows < page.num_values;
  seen_data_ = dropped_ = true;
  rows_left_ -= page.num_values;
  page_levels_->Pass(rows, within);
  return true;
}

std::pair<int64_t, bool> PageLevels::CountRows(const Page& page, std::span<const uint8_t> bytes) const {
  RleDecoder decoder;
  decoder.Reset(bytes, std::bit_width(unsigned(max_rep)));
  std::array<int16_t, 512> some;
  int64_t rows = 0;
  bool within = false;
  for (int32_t at = 0; at < page.num_values;) {
    const auto part = std::span(some).first(std::min<size_t>(page.num_values - at, some.size()));
    decoder.Read(part);
    if (!at) within = part.front() != 0;
    uint32_t begun = 0;
    for (const auto level : part) begun += !level;
    rows += begun;
    at += static_cast<int32_t>(part.size());
  }
  return {rows, within};
}

bool ColumnReader::UnpackStart(uint32_t rows) {
  const auto& page = encoded_;
  const bool v2 = page.type == format::PageType::DATA_PAGE_V2;
  const bool indices = page.encoding == format::Encoding::RLE_DICTIONARY || page.encoding == format::Encoding::PLAIN_DICTIONARY;
  if (!decoding_ || page.type == format::PageType::DICTIONARY_PAGE || page_levels_ || type_ == Type::Boolean ||
      (!indices && (page.encoding != format::Encoding::PLAIN || physical_.fixed))) return false;
  const size_t all = decoded_.size();
  size_t levels = v2 ? size_t(page.repetition_bytes) + size_t(page.definition_bytes) : 0;
  if (!v2 && nullable_) {
    if (page.definition_encoding == format::Encoding::RLE) {
      Unpack(sizeof(uint32_t));
      uint32_t length = 0;
      if (all >= sizeof(length)) std::memcpy(&length, decoded_.data(), sizeof(length));
      levels = sizeof(length) + size_t{length};
    } else levels = (size_t(page.num_values) * DefinitionLevels::BitsOf(definition_) + 7) / 8;
  }
  constexpr size_t kLargestValue = 16, kHeaders = 64;
  size_t value = kLargestValue;
  // Of texts, nobody knows how long these are. If they are more than twice as long as all on average, they end in the zeros.
  if (!indices && type_.has_byte_offsets()) value = 2 * (all / std::max(1, page.num_values) + sizeof(uint32_t));
  unpacked_ = Unpack(levels + kHeaders + (size_t(prefix_) + rows) * value) ? all : Unpacked();
  std::memset(decoded_.data() + unpacked_, 0, all - unpacked_);
  FinishDecoded();
  return true;
}

void ColumnReader::FinishDecoded() {
  auto decoded = std::move(decoded_).Freeze();
  if (save_pages_) pages_->Save(page_offset_, encoded_, decoded);
  encoded_.data = std::move(decoded);
  decoding_ = false;
  FinishPage(std::move(encoded_));
}

FloatEntries ColumnReader::ReadFloatEntries(PageInput& dictionary) {
  if (!dictionary.Prepare()) Invalid("truncated Parquet dictionary");
  auto page = dictionary.Take();
  if (page.type != format::PageType::DICTIONARY_PAGE || page.skipped) Invalid("invalid Parquet dictionary page order");
  LoadPage(std::move(page));
  while (decoding_)
    if (size_t quantum = SIZE_MAX; AdvanceDecoder(quantum)) FinishDecoded();
  FloatEntries found;
  const auto look = [&]<class Float>(Float value) {
    for (size_t at = 0; at + sizeof(value) <= dictionary_.size(); at += sizeof(value)) {
      std::memcpy(&value, dictionary_.data() + at, sizeof(value));
      found.nan |= std::isnan(value);
      if (value == 0) (std::signbit(value) ? found.minus_zero : found.zero) = true;
    }
  };
  if (type_ == Type::Float32) look(float{});
  else look(double{});
  return found;
}

void ColumnReader::CheckDictionary(const Page& page) const {
  if (page.num_values < 0) Invalid("Parquet page exceeds its declared row count");
  if (type_ == Type::Boolean)
    throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet Boolean dictionary");
  if (!page.late && (seen_dictionary_ || seen_data_ || late_dictionary_)) Invalid("invalid Parquet dictionary page order");
  if (page.encoding != format::Encoding::PLAIN &&
      page.encoding != format::Encoding::PLAIN_DICTIONARY)
    Invalid("invalid Parquet dictionary encoding");
}

void ColumnReader::LoadPage(Page page) {
  const bool dictionary = page.type == format::PageType::DICTIONARY_PAGE;
  const bool v2 = page.type == format::PageType::DATA_PAGE_V2;
  if (!dictionary && !v2 && page.type != format::PageType::DATA_PAGE) return;
  if (dictionary) CheckDictionary(page);
  else if (page.num_values < 0 || page.num_values > rows_left_)
    Invalid("Parquet page exceeds its declared row count");
  int32_t levels_bytes = 0;
  if (v2) {
    if (page.repetition_bytes < 0 || page.definition_bytes < 0 ||
        page.repetition_bytes > page.uncompressed_size ||
        page.definition_bytes > page.uncompressed_size - page.repetition_bytes ||
        (page_levels_ ? page.num_rows < 0 || page.num_rows > page.num_values : page.num_rows != page.num_values) ||
        page.num_nulls < Page::kNobodyCounted || page.num_nulls > page.num_values || (!nullable_ && page.num_nulls > 0))
      Invalid("invalid flat Parquet V2 page");
    levels_bytes = page.repetition_bytes + page.definition_bytes;
  }
  const bool compressed = codec_ != Codec::Uncompressed && (!v2 || page.compressed);
  if (compressed) {
    if (levels_bytes > page.data.size()) Invalid("truncated Parquet V2 levels");
    if (pages_ && !save_pages_) {
      auto decoded = pages_->Take(page_offset_, page);
      if (decoded.size()) {
        page.data = std::move(decoded);
        FinishPage(std::move(page));
        return;
      }
    }
    auto decoded = MutableBuffer::Allocate(budget_, page.uncompressed_size);
    if (levels_bytes) std::memcpy(decoded.data(), page.data.data(), levels_bytes);
    const auto size = page.uncompressed_size - levels_bytes;
    // Some writers use a zero-length compressed area for all-null V2 pages.
    const bool omitted = v2 && (page.num_values == page.num_nulls || page.num_nulls == Page::kNobodyCounted) && page.data.size() == size_t(levels_bytes);
    if (size || (codec_ != Codec::Zstd && !omitted)) {
      encoded_ = std::move(page);
      decoded_ = std::move(decoded);
      const auto input = std::span(encoded_.data.data(), encoded_.data.size()).subspan(levels_bytes);
      const auto output = std::span(decoded_.data(), decoded_.size()).subspan(levels_bytes);
      if (codec_ == Codec::Zstd) {
        decoder_.Begin(input, output);
      } else if (codec_ == Codec::Gzip) {
        if (!gzip_) gzip_ = std::allocate_shared<parquet_gzip::Decoder>(
            ResourceAllocator<parquet_gzip::Decoder>(std::make_shared<BudgetResource>(budget_)));
        gzip_->Begin(input, output);
      } else if (codec_ == Codec::Brotli) {
        if (!brotli_) {
          auto resource = std::make_shared<BudgetResource>(budget_);
          brotli_ = std::allocate_shared<parquet_brotli::Decoder>(
              ResourceAllocator<parquet_brotli::Decoder>(resource), resource);
        }
        brotli_->Begin(input, output);
      } else {
        const auto codec = codec_ == Codec::Snappy ? ParquetCompression::Snappy : ParquetCompression::Lz4Raw;
        block_decoder_.Begin(codec, input, output);
      }
      decoding_ = true;
      looked_ = false;
      return;
    }
    page.data = std::move(decoded).Freeze();
  }
  FinishPage(std::move(page));
}

// Split streams use the non-null count as their stride. Check the levels
// before transposing or publishing any subset of the page.
uint32_t ColumnReader::CountPresent(uint32_t rows) const {
  if (!nullable_ || !rows) return rows;
  if (page_levels_) {
    const auto& definitions = page_levels_->definitions;
    return std::ranges::count(std::span(definitions).subspan(definitions.size() - page_left_, rows), page_levels_->max_def);
  }
  auto levels = definitions_;
  if (levels.SkipValues(rows)) return rows;
  if (levels.SkipNulls(rows)) return 0;
  uint32_t present = 0;
  std::array<int16_t, 256> block;
  while (rows) {
    const auto part = std::span(block).first(std::min<size_t>(rows, block.size()));
    present += levels.Read(part);
    rows -= part.size();
  }
  return present;
}

int32_t PageLevels::Decode(const Page& page, std::span<const uint8_t> bytes, bool v2) {
  const auto size = bytes.size();
  auto read = [&](std::pmr::vector<int16_t>& out, int16_t max, int32_t length, int32_t encoding) {
    out.assign(page.num_values, 0);
    if (!max) {
      if (v2 && length) Invalid("unexpected Parquet level stream");
      return;
    }
    const auto width = std::bit_width(unsigned(max));
    if (!v2 && encoding == format::Encoding::BIT_PACKED) {
      const size_t n = (uint64_t(page.num_values) * width + 7) / 8;
      if (n > bytes.size()) Invalid("truncated Parquet packed levels");
      size_t bit = 0;
      for (auto& level : out)
        for (unsigned i = 0; i < width; ++i, ++bit)
          level = level * 2 + ((bytes[bit / 8] >> (7 - bit % 8)) & 1);
      bytes = bytes.subspan(n);
    } else {
      if (!v2) {
        if (encoding != format::Encoding::RLE || bytes.size() < 4) Invalid("invalid Parquet level stream");
        std::memcpy(&length, bytes.data(), 4);
        bytes = bytes.subspan(4);
      }
      if (length < 0 || size_t(length) > bytes.size()) Invalid("truncated Parquet levels");
      RleDecoder decoder;
      decoder.Reset(bytes.first(length), width);
      decoder.Read(out);
      if (!decoder.FinishedLevels()) Invalid("excess Parquet levels");
      bytes = bytes.subspan(length);
    }
    if (std::ranges::any_of(out, [&](int16_t v) { return v < 0 || v > max; }))
      Invalid("Parquet level exceeds its schema");
  };
  read(repetitions, max_rep, page.repetition_bytes, page.repetition_encoding);
  read(definitions, max_def, page.definition_bytes, page.definition_encoding);
  // Until version 12, Arrow wrote the number of items for that of the rows, and such a page can begin inside of a row. It took the NULLs
  // from the statistics, and wrote that there are none if it made no statistics. So as many rows as items says nothing,
  // and no NULL beside that does not either. The levels decide then. They also do if nobody has counted the NULLs.
  const bool knows_rows = page.num_rows != page.num_values, knows_nulls = page.num_nulls > 0 || (page.num_nulls == 0 && knows_rows);
  if (v2 && ((knows_rows && (std::ranges::count(repetitions, 0) != page.num_rows || (!repetitions.empty() && repetitions.front() != 0))) ||
             (knows_nulls && std::ranges::count(definitions, max_def) != page.num_values - page.num_nulls)))
    Invalid("Parquet V2 row or null count disagrees with levels");
  return static_cast<int32_t>(size - bytes.size());
}

// A page in a file has less than 2 GiB, and what reads one counts on that: the offsets of texts have 32 bits. Values can
// need more room once they are converted.
static size_t ConvertedPageBytes(uint32_t levels, uint32_t values, size_t each) {
  const auto bytes = uint64_t{levels} + uint64_t{values} * each;
  if (bytes > LargestConvertedPage())
    throw EngineError(ErrorCode::ResourceLimit, "a Parquet page is too large to convert its values");
  return bytes;
}

std::atomic<uint64_t>& LargestConvertedPage() {
  static std::atomic<uint64_t> bytes{INT32_MAX};
  return bytes;
}

std::atomic<std::atomic<uint64_t>*>& TextLengthsRead() {
  static constinit std::atomic<std::atomic<uint64_t>*> count{nullptr};
  return count;
}

void ColumnReader::FinishPage(Page page) {
  const bool dictionary = page.type == format::PageType::DICTIONARY_PAGE;
  const bool v2 = page.type == format::PageType::DATA_PAGE_V2;
  int32_t levels_bytes = v2 ? page.repetition_bytes + page.definition_bytes : 0;
  if (page.data.size() != static_cast<std::size_t>(page.uncompressed_size))
    Invalid("Parquet page size disagrees with header");
  page_ = std::move(page.data);
  const auto* data = reinterpret_cast<const uint8_t*>(page_.data());
  const auto bytes = static_cast<int32_t>(page_.size());
  if (dictionary) {
    if (type_.has_byte_offsets()) {
      if (physical_.fixed) {
        if (uint64_t(page.num_values) * physical_.fixed != page_.size()) Invalid("the values of a Parquet page do not fit its size");
        auto entries = MutableBuffer::Allocate(budget_, ConvertedPageBytes(0, page.num_values, sizeof(uint32_t) + physical_.fixed_length()));
        AddLengths({data, page_.size()}, entries.data());
        page_ = std::move(entries).Freeze();
      }
      std::span entries(reinterpret_cast<const uint8_t*>(page_.data()), page_.size());
      dictionary_size_ = page.num_values;
      longest_entry_.reset();
      seen_dictionary_ = true;
      if (type_.is_text()) CheckDictionaryText(entries);
      if (!string_filters_.empty() && !MostlyDistinct()) {
        FilterDictionary(entries);
        return;
      }
      if (project_lengths_) {
        if (dictionary_size_ > entries.size() / 4) Invalid("invalid PLAIN string count");
        auto lengths = MutableBuffer::Allocate(budget_, dictionary_size_ * sizeof(int32_t));
        auto* out = reinterpret_cast<int32_t*>(lengths.data());
        for (uint32_t i = 0; i < dictionary_size_; ++i) out[i] = static_cast<int32_t>(TakePlainString(entries).size());
        if (!entries.empty()) Invalid("trailing PLAIN string data");
        dictionary_lengths_ = std::move(lengths).Freeze();
        return;
      }
      shared_dictionary_.reset(), text_of_row_.reset();
      string_dictionary_ = DecodeDenseStrings(budget_, entries, page.num_values, true);
      dictionary_string_width_ = dictionary_size_ && StringOffset(string_dictionary_, 0) == 0
          ? StringOffset(string_dictionary_, 1) : 0;
      for (uint32_t i = 1; dictionary_string_width_ && i < dictionary_size_; ++i) {
        if (StringOffset(string_dictionary_, i + 1) - StringOffset(string_dictionary_, i) != dictionary_string_width_)
          dictionary_string_width_ = 0;
      }
      return;
    }
    const auto dictionary_bytes = uint64_t(page.num_values) * (physical_.stored ? physical_.stored : encoding_.bytes);
    if (dictionary_bytes > page_.size()) Invalid("truncated Parquet dictionary");
    dictionary_ = page_.Slice(0, dictionary_bytes);
    dictionary_size_ = page.num_values;
    if (physical_.stored && dictionary_size_) {
      auto wide = MutableBuffer::Allocate(budget_, CheckedSize(dictionary_size_, encoding_.bytes));
      Convert({dictionary_.data(), size_t(dictionary_bytes)}, wide.data());
      dictionary_ = std::move(wide).Freeze();
    }
    // A decimal dictionary often uses INT64 for precision even when every
    // actual unscaled value fits INT32. Narrow the dictionary once so scans
    // can gather and compare twice as many values per vector. Entries in byte
    // arrays become numbers here, so that not every row has to turn them around.
    if (type_.id() == TypeId::Decimal128 && physical_.bytes <= 8 && (physical_.big_endian || physical_.bytes == 8) &&
        std::endian::native == std::endian::little && dictionary_size_) {
      VisitDecoder<int64_t>(physical_, [&](auto decode) {
        const auto* src = dictionary_.data();
        auto value = [&](size_t i) { return decode(src + physical_.bytes * i); };
        uint32_t i = 0;
        while (i < dictionary_size_ && value(i) == static_cast<int32_t>(value(i))) ++i;
        const bool narrow = i == dictionary_size_;
        if (!narrow && !physical_.big_endian) return;
        try {
          auto packed = MutableBuffer::Allocate(budget_, CheckedSize(dictionary_size_, narrow ? 4 : 8));
          const auto pack = [&]<class T>(T* out) {
            for (uint32_t j = 0; j < dictionary_size_; ++j) out[j] = static_cast<T>(value(j));
          };
          if (narrow) pack(reinterpret_cast<int32_t*>(packed.data()));
          else pack(reinterpret_cast<int64_t*>(packed.data()));
          dictionary_ = std::move(packed).Freeze();
          dictionary_encoding_ = {static_cast<uint8_t>(narrow ? 4 : 8), false};
        } catch (const EngineError& error) {
          if (error.code() != ErrorCode::ResourceLimit) throw;
        }
      });
    }
    if (type_.integer_bits() && type_.integer_bits() < 32 && physical_.bytes == 4 && !physical_.big_endian &&
        std::endian::native == std::endian::little) {
      const int bits = type_.integer_bits();
      const int64_t minimum = type_.is_unsigned_integer() ? 0 : -(int64_t{1} << (bits - 1));
      const int64_t maximum = minimum + (int64_t{1} << bits) - 1;
      dictionary_fits_ = true;
      for (uint32_t i = 0; i < dictionary_size_; ++i) {
        int32_t value;
        std::memcpy(&value, dictionary_.data() + size_t{i} * 4, 4);
        dictionary_fits_ &= value >= minimum && value <= maximum;
      }
    }
    seen_dictionary_ = true;
    // Without an entry, or with more bytes than entries, the page is damaged or
    // the chunk has no values. Let the data pages show which.
    entries_rejected_ = skip_rejected_ && dictionary_size_ && dictionary_bytes == page_.size() && !MayPassDictionary();
    return;
  }
  seen_data_ = true;
  page_left_ = page.num_values;
  // How many values there are by the header, or -1 if it does not say so. That there is no NULL can also mean that nobody has counted
  // them, see PageLevels::Decode().
  const bool counted = page.num_nulls > 0 || (page.num_nulls == 0 && page.num_rows != page.num_values);
  const int32_t stated = v2 && (counted || !nullable_) ? page.num_values - std::max(page.num_nulls, 0) : -1;
  const auto disagrees = [&](uint32_t present) { return stated >= 0 && present != uint32_t(stated); };
  bool packed_levels = false;
  if (page_levels_) {
    page_left_ = 0;
    if (page_levels_->to_pass && !std::exchange(looked_, false) && PassPage(page, {data, v2 ? size_t(page.repetition_bytes) : page_.size()})) return;
    levels_bytes = page_levels_->Decode(page, {data, page_.size()}, v2);
    page_levels_->whole_rows = v2 && page.num_rows < page.num_values;  // See PageInput::SetRepeated().
    page_levels_->Take();
    dropped_ = false;
    page_left_ = page_levels_->definitions.size();
    rows_left_ -= page.num_values - page_left_;
  } else if (nullable_) {
    if (v2) definitions_.Reset({data + page.repetition_bytes, std::size_t(page.definition_bytes)}, definition_);
    else if (page.definition_encoding == format::Encoding::RLE) {
      if (bytes < 4) Invalid("truncated Parquet definition length");
      uint32_t length;
      std::memcpy(&length, data, sizeof(length));
      if (length > static_cast<uint32_t>(bytes - 4)) Invalid("truncated Parquet definition levels");
      definitions_.Reset({data + 4, length}, definition_);
      levels_bytes = 4 + length;
    } else if (page.definition_encoding == format::Encoding::BIT_PACKED) {
      const auto packed = (int64_t(page_left_) * DefinitionLevels::BitsOf(definition_) + 7) / 8;
      if (packed > bytes) Invalid("truncated Parquet packed levels");
      levels_bytes = static_cast<int32_t>(packed);
      packed_levels = true;
      definitions_.ResetPacked({data, size_t(packed)}, definition_);
    } else throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet definition encoding");
  }
  plain_ = nullptr;
  delta_active_ = false;
  // Clear any run left from the previous page, so a page whose own encoding
  // sets no indices cannot read through the last page's dictionary stream.
  indices_.Reset({}, 0);
  dictionary_indices_ = page.encoding == format::Encoding::RLE_DICTIONARY ||
                        page.encoding == format::Encoding::PLAIN_DICTIONARY;
  encoding_ = dictionary_indices_ ? dictionary_encoding_ : physical_;
  plain_strings_.reset();
  delta_strings_.reset();
  if (type_ == Type::Boolean) {
    if (!page_levels_ && v2 && (page.repetition_bytes || (!nullable_ && page.definition_bytes)))
      Invalid("unexpected Parquet Boolean levels");
    boolean_rle_ = page.encoding == format::Encoding::RLE;
    boolean_offset_ = 0;
    expected_booleans_ = stated;
    borrowed_ = false;
    plain_bytes_ = bytes - levels_bytes;
    if (page.encoding == format::Encoding::PLAIN) {
      plain_ = data + levels_bytes;
    } else if (boolean_rle_) {
      // Both V1 and V2 prefix Boolean values with their encoded byte length.
      if (plain_bytes_ < 4) Invalid("truncated Parquet Boolean RLE length");
      uint32_t length;
      std::memcpy(&length, data + levels_bytes, 4);
      if (length != uint32_t(plain_bytes_ - 4)) Invalid("invalid Parquet Boolean RLE length");
      indices_.Reset({data + levels_bytes + 4, length}, 1);
    } else {
      throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet Boolean encoding");
    }
    return;
  }
  // Puts other values behind the levels, on one lease. So a nullable page can release its input at once.
  const auto replace = [&](uint32_t present, size_t bytes_each, const auto& fill) {
    const auto size = ConvertedPageBytes(levels_bytes, present, bytes_each);
    auto words = MutableBuffer::Allocate(budget_, size);
    if (levels_bytes) std::memcpy(words.data(), data, levels_bytes);
    fill(words.data() + levels_bytes);
    page_ = std::move(words).Freeze();
    data = reinterpret_cast<const uint8_t*>(page_.data());
    plain_ = data + levels_bytes;
    plain_bytes_ = static_cast<int32_t>(size - levels_bytes);
    if (nullable_ && !page_levels_) {
      if (packed_levels) definitions_.ResetPacked({data, size_t(levels_bytes)}, definition_);
      else {
        const auto prefix = v2 ? page.repetition_bytes : 4;
        definitions_.Reset({data + prefix, size_t(levels_bytes - prefix)}, definition_);
      }
    }
  };
  if (physical_.fixed && !dictionary_indices_) {
    const auto present = CountPresent(page_left_);
    std::span values(data + levels_bytes, size_t(bytes - levels_bytes));
    const auto fills_page = [&] { return uint64_t{present} * physical_.fixed == values.size(); };
    Buffer decoded;
    if (page.encoding == format::Encoding::BYTE_STREAM_SPLIT && fills_page() && present) {
      auto joined = MutableBuffer::Allocate(budget_, values.size());
      JoinStreams(values.data(), present, physical_.fixed, joined.data());
      decoded = std::move(joined).Freeze();
    } else if (page.encoding == format::Encoding::DELTA_BYTE_ARRAY) {
      const auto strings = DecodeStringPage(values, page.num_values);
      for (size_t i = 0; i < string_count_; ++i)
        if (StringOffset(strings, i + 1) != int64_t(i + 1) * physical_.fixed) Invalid("a Parquet value has another length than its type");
      decoded = strings.values;
      values = {};
    } else if (page.encoding != format::Encoding::PLAIN && page.encoding != format::Encoding::BYTE_STREAM_SPLIT) {
      throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet encoding of values with a fixed length");
    }
    if (decoded.size()) values = {reinterpret_cast<const uint8_t*>(decoded.data()), decoded.size()};
    if (!fills_page() || disagrees(present))
      Invalid("the values of a Parquet page do not fit its size");
    const auto each = sizeof(uint32_t) + physical_.fixed_length();
    if (present) replace(present, each, [&](std::byte* dest) { AddLengths(values, dest); });
    plain_strings_.emplace(data + levels_bytes, present * each);
    borrowed_ = false;
    return;
  }
  if (type_.has_byte_offsets() && page.encoding == format::Encoding::PLAIN) {
    plain_strings_.emplace(data + levels_bytes, size_t(bytes - levels_bytes));
    borrowed_ = false;
    return;
  }
  if (type_.has_byte_offsets() && !dictionary_indices_) {
    const std::span values(data + levels_bytes, size_t(bytes - levels_bytes));
    borrowed_ = false;
    if (page.encoding == format::Encoding::DELTA_LENGTH_BYTE_ARRAY) {
      delta_.Reset(values, 32, page.num_values);
      if (disagrees(delta_.remaining())) Invalid("Parquet delta count disagrees with V2 null count");
      delta_strings_ = delta_.End();
      return;
    }
    if (page.encoding != format::Encoding::DELTA_BYTE_ARRAY)
      throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet string encoding");
    strings_ = DecodeStringPage(values, page.num_values);
    string_index_ = 0;
    return;
  }
  // Of a number in the page.
  const size_t width = physical_.stored ? physical_.stored : encoding_.bytes;
  switch (page.encoding) {
    case format::Encoding::BYTE_STREAM_SPLIT: {
      const auto present = CountPresent(page_left_);
      plain_bytes_ = bytes - levels_bytes;
      if (disagrees(present) || uint64_t(present) * width != static_cast<uint32_t>(plain_bytes_))
        Invalid("Parquet BYTE_STREAM_SPLIT size disagrees with definition levels");
      plain_ = data + levels_bytes;
      if (!present) break;
      replace(present, width, [&](std::byte* dest) { JoinStreams(plain_, present, width, dest); });
      break;
    }
    case format::Encoding::DELTA_BINARY_PACKED:
      if ((type_.is_floating() && !physical_.integers) || encoding_.big_endian || physical_.stored_big_endian || width > 8)
        Invalid("Parquet delta encoding requires integer storage");
      delta_.Reset({data + levels_bytes, std::size_t(bytes - levels_bytes)}, static_cast<unsigned>(width * 8), page.num_values);
      if (disagrees(delta_.remaining())) Invalid("Parquet delta count disagrees with V2 null count");
      delta_active_ = true;
      break;
    case format::Encoding::PLAIN:
      plain_ = data + levels_bytes;
      plain_bytes_ = bytes - levels_bytes;
      break;
    case format::Encoding::RLE_DICTIONARY:
    case format::Encoding::PLAIN_DICTIONARY:
      if (!seen_dictionary_) Invalid("Parquet dictionary indices precede dictionary");
      if (bytes == levels_bytes) indices_.Reset({}, 0);  // All-null pages may omit indices.
      else indices_.Reset({data + levels_bytes + 1, std::size_t(bytes - levels_bytes - 1)}, data[levels_bytes]);
      break;
    default:
      throw EngineError(ErrorCode::NotImplemented, "unsupported Parquet data encoding");
  }
  if (physical_.stored && !dictionary_indices_) {
    // From here on, this is a page of the type of the column in PLAIN encoding.
    const auto present = CountPresent(page_left_);
    const auto narrow = size_t{present} * width;
    if (delta_active_ && delta_.remaining() != present) Invalid("Parquet delta count disagrees with definition levels");
    if (!present) {
      plain_ = data + levels_bytes;
      plain_bytes_ = 0;
    } else if (delta_active_) {
      replace(present, encoding_.bytes, [&](std::byte* dest) {
        const auto read = [&]<class Number>(Number) {
          std::array<Number, 1024> numbers;
          for (uint32_t done = 0; done < present;) {
            const auto part = std::span(numbers).first(std::min<size_t>(numbers.size(), present - done));
            delta_.Read(part);
            Convert(std::as_bytes(part), dest + size_t{done} * encoding_.bytes);
            done += static_cast<uint32_t>(part.size());
          }
        };
        if (width == sizeof(int64_t)) read(int64_t{});
        else read(int32_t{});
      });
    } else {
      if (narrow > uint64_t(plain_bytes_)) Invalid("truncated Parquet PLAIN values");
      replace(present, encoding_.bytes, [&](std::byte* dest) {
        Convert({reinterpret_cast<const std::byte*>(plain_), narrow}, dest);
      });
    }
    delta_active_ = false;
  }
  borrowed_ = plain_ && !encoding_.big_endian &&
              std::endian::native == std::endian::little;
}

void ColumnReader::AddLengths(std::span<const uint8_t> values, std::byte* to) const {
  const uint32_t length = physical_.fixed_length();
  const auto add = [&](const auto& copy) {
    for (const auto *from = values.data(), *end = from + values.size(); from != end; from += physical_.fixed) {
      std::memcpy(to, &length, sizeof(length));
      copy(reinterpret_cast<const std::byte*>(from), to + sizeof(length));
      to += sizeof(length) + length;
    }
  };
  if (physical_.uuid) add([](const auto* from, auto* text) { WriteUuid(from, text); });
  else if (length == 16) add([](const auto* from, auto* bytes) { std::memcpy(bytes, from, 16); });
  else add([&](const auto* from, auto* bytes) { std::memcpy(bytes, from, length); });
}

void ColumnReader::Convert(std::span<const std::byte> from, std::byte* to) const {
  if (ConvertNumbers(type_, physical_, from, to)) return;
  const auto start = "Parquet column \"" + std::string(name_) + "\" has ", file = "in file \"" + std::string(file_) + "\"";
  if (physical_.decimals) throw EngineError(ErrorCode::Invalid, start + "a number with more digits than its type allows, " + file);
  if (physical_.integers)
    throw EngineError(ErrorCode::Invalid, start + "an integer " + file + " that " + type_.ToString() + ", its type in other files, does not hold exactly. Read this file apart to keep it");
  throw EngineError(ErrorCode::Invalid, start + (physical_.stored == kInt96Bytes ? "an INT96 timestamp" : "a time") + " outside of the range of its type " +
                                        type_.ToString() + ", " + file);
}

// A column of up to 18 digits is stored in 64 bits in many places. Only a field of more than eight bytes can
// hold a value that does not fit there.
template <class Word>
void ColumnReader::CheckDecimals(const Word* values, size_t count) const {
  if constexpr (sizeof(Word) == sizeof(Int128)) {
    if (type_.id() != TypeId::Decimal128 || type_.precision() > 18) return;
    bool fit = true;
    for (size_t i = 0; i < count; ++i) fit &= values[i] == static_cast<int64_t>(values[i]);
    if (!fit)
      throw EngineError(ErrorCode::Invalid, "Parquet column \"" + std::string(name_) + "\" has a value with more digits than its type " +
                                            type_.ToString() + " allows, in file \"" + std::string(file_) + "\"");
  }
}

template <class Word>
void ColumnReader::ReadValues(Word* out, int count) {
  auto gather = [&](auto decode) {
    const auto* dictionary = dictionary_.data();
    const size_t width = sizeof(Word) < 4 ? sizeof(int32_t) : encoding_.bytes;
    std::array<uint32_t, 1024> indices;
    while (count) {
      const auto n = std::min<int>(count, indices.size());
      if (const auto id = indices_.ReadRepeated(n)) {
        if (*id >= dictionary_size_) Invalid("Parquet dictionary index out of bounds");
        FillRun(out, n, decode(dictionary + *id * width));
      } else {
        ReadIndices(std::span(indices).first(n));
#if defined(QUIXOTE_HAS_RLE_AVX2)
        if (!encoding_.big_endian && sizeof(Word) == width &&
            (sizeof(Word) == 4 || sizeof(Word) == 8) && __builtin_cpu_supports("avx2"))
          GatherAvx2(dictionary, indices.data(), reinterpret_cast<std::byte*>(out), n, sizeof(Word));
        else
#endif
        if constexpr (sizeof(Word) < 4) {
          if (dictionary_fits_) {
            // The page's IDs and the dictionary's values are both checked.
            // Local pointers keep the loop from reloading `out` after each store.
            auto* dest = out;
            const auto* ids = indices.data();
            const auto* entries = dictionary;
            for (const auto* end = ids + n; ids != end; ++ids, ++dest) {
              int32_t value;
              std::memcpy(&value, entries + size_t{*ids} * 4, 4);
              *dest = static_cast<Word>(value);
            }
          } else {
            for (int i = 0; i < n; ++i) out[i] = decode(dictionary + indices[i] * width);
          }
        } else {
          for (int i = 0; i < n; ++i) out[i] = decode(dictionary + indices[i] * width);
        }
      }
      out += n;
      count -= n;
    }
  };
  if constexpr (sizeof(Word) < 4) {
    // An unused dictionary entry may exceed the annotated width, so check
    // each referenced INT32 before writing the narrow result.
    gather([](const std::byte* data) {
      int32_t value;
      std::memcpy(&value, data, 4);
      if (!std::in_range<Word>(value)) Invalid("Parquet integer exceeds annotated width");
      return static_cast<Word>(value);
    });
  } else if (delta_active_) {
    if constexpr (sizeof(Word) <= 8) delta_.Read({out, std::size_t(count)});
    else Invalid("Parquet delta encoding requires integer storage");
  } else if (plain_) {
    const int64_t bytes = int64_t(count) * encoding_.bytes;
    if (bytes > plain_bytes_) Invalid("truncated Parquet PLAIN values");
    if (!encoding_.big_endian && std::endian::native == std::endian::little) {
      if (bytes) std::memcpy(out, plain_, bytes);
    } else VisitDecoder<Word>(encoding_, [&](auto decode) {
      for (int i = 0; i < count; ++i) out[i] = decode(reinterpret_cast<const std::byte*>(plain_) + std::size_t(i) * encoding_.bytes);
    });
    plain_ += bytes;
    plain_bytes_ -= bytes;
  } else VisitDecoder<Word>(encoding_, gather);
}

void ColumnReader::ReadIndices(std::span<uint32_t> out) {
  indices_.Read(out);
  // The RLE decoder validates its bit width, including repeated runs.
  if ((uint64_t{1} << indices_.width()) > dictionary_size_ && !DictionaryIdsValid(out, dictionary_size_))
    Invalid("Parquet dictionary index out of bounds");
}


int ColumnReader::ReadLevels(int count, std::pmr::vector<int16_t>& levels) {
  if (!nullable_) return count;
  if (page_levels_) {
    const auto offset = page_levels_->definitions.size() - page_left_;
    const auto defs = std::span(page_levels_->definitions).subspan(offset, count);
    levels.resize(count);
    std::ranges::transform(defs, levels.begin(), [&](auto d) { return d == page_levels_->max_def; });
    return std::ranges::count(levels, 1);
  }
  // Callers inspect individual levels only when at least one value is null.
  if (definitions_.SkipValues(count)) return count;
  levels.resize(count);
  return static_cast<int>(definitions_.Read(levels));
}

bool ColumnReader::CanBorrow(uint32_t count) const {
  if (assembled_) return count <= uint32_t(page_left_);
  if (!borrowed_ || count > page_left_ || (type_.integer_bits() && type_.integer_bits() < 32))
    return false;
  if (!nullable_) return true;
  if (page_levels_) {
    const auto begin = page_levels_->definitions.size() - page_left_;
    return std::ranges::all_of(std::span(page_levels_->definitions).subspan(begin, count),
                               [&](auto level) { return level == page_levels_->max_def; });
  }
  auto levels = definitions_;
  return levels.SkipValues(count);
}

bool ColumnReader::ContainsConsecutiveKeys(int64_t first, uint32_t rows) const {
  if constexpr (std::endian::native != std::endian::little) return false;
  if (page_left_ != rows || !plain_ || (type_ != Type::Int64 && type_ != Type::Int32) ||
      encoding_.big_endian || (encoding_.bytes != 4 && encoding_.bytes != 8) ||
      uint64_t(rows) * encoding_.bytes > uint64_t(plain_bytes_)) return false;
  if (nullable_) {
    auto levels = definitions_;
    if (!levels.SkipValues(rows)) return false;
  }
  auto matches = [&]<typename T>() {
    for (uint32_t i = 0; i < rows; ++i) {
      T value;
      std::memcpy(&value, plain_ + size_t(i) * sizeof(T), sizeof(T));
      if (uint64_t(value) != uint64_t(first) + i) return false;
    }
    return true;
  };
  return encoding_.bytes == 4 ? matches.template operator()<int32_t>() : matches.template operator()<int64_t>();
}

ColumnReader::ReadBuffers ColumnReader::ReserveRead(uint32_t count) const {
  ReadBuffers buffers;
  if (CanBorrow(count)) return buffers;
  buffers.values = MutableBuffer::Allocate(budget_, std::size_t(count) * StorageWidth());
  if (nullable_) {
    auto definitions = definitions_;
    if (page_levels_ || !definitions.SkipValues(count))
      buffers.validity = MutableBuffer::Allocate(budget_, (count + 7) / 8);
  }
  return buffers;
}

Column ColumnReader::Read(uint32_t count, std::pmr::vector<int16_t>& levels, ReadBuffers buffers) {
  if (constant()) {
    if (count > BatchSize() || count * size_t{StorageWidth()} > constant_.size()) Invalid("invalid Parquet read count");
    rows_left_ -= count;
    page_left_ -= count;
    return {constant_, {}, 0, PrivateWidth()};
  }
  if (assembled_) {
    if (count > page_left_ || skipped_page_) Invalid("invalid nested Parquet read count");
    auto col = assembled_->column();
    col.offset += nested_offset_;
    nested_offset_ += count;
    rows_left_ -= count;
    page_left_ -= count;
    return col;
  }
  if (type_ == Type::Boolean) return ReadBooleans(count, levels);
  if (type_.has_byte_offsets()) return CheckText(ReadStrings(count, levels), count);
  switch (StorageWidth()) {
    case 4: {
      if (!type_.integer_bits() || type_.integer_bits() >= 32)
        return ReadTyped<int32_t>(count, levels, buffers);
      if (dictionary_indices_ && encoding_.bytes == 4 && !encoding_.big_endian &&
          std::endian::native == std::endian::little) {
        switch (type_.id()) {
          case TypeId::Int8: return ReadTyped<int8_t>(count, levels, buffers);
          case TypeId::UInt8: return ReadTyped<uint8_t>(count, levels, buffers);
          case TypeId::Int16: return ReadTyped<int16_t>(count, levels, buffers);
          case TypeId::UInt16: return ReadTyped<uint16_t>(count, levels, buffers);
          default: break;
        }
      }
      return PackNarrow(ReadTyped<int32_t>(count, levels, buffers), count);
    }
    case 8: return ReadTyped<int64_t>(count, levels, buffers);
    default: return ReadTyped<Int128>(count, levels, buffers);
  }
}

Column ColumnReader::PackNarrow(Column physical, size_t rows) const {
  const int bits = type_.integer_bits();
  const int minimum = type_.is_unsigned_integer() ? 0 : -(1 << (bits - 1));
  const int maximum = minimum + (1 << bits) - 1;
  auto values = MutableBuffer::Allocate(budget_, rows * (bits / 8));
  const auto* input = physical.values.data();
  auto* out = values.data();
  for (size_t i = 0; i < rows; ++i) {
    int32_t v;
    std::memcpy(&v, input + 4 * i, 4);
    if (v < minimum || v > maximum) Invalid("Parquet integer exceeds annotated width");
    if (bits == 8) out[i] = std::byte(static_cast<uint8_t>(v));
    else {
      const auto narrow = static_cast<uint16_t>(v);
      std::memcpy(out + 2 * i, &narrow, 2);
    }
  }
  return {std::move(values).Freeze(), std::move(physical.validity)};
}

Column ColumnReader::ReadBooleans(uint32_t count, std::pmr::vector<int16_t>& levels,
                                  std::optional<std::span<const uint32_t>> selection) {
  if (!count || count > rows_left_ || count > page_left_) Invalid("invalid Parquet read count");
  const size_t output_rows = selection ? selection->size() : count;
  const size_t bytes = (output_rows + 7) / 8;
  MutableBuffer values, validity;
  if (bytes) {
    values = MutableBuffer::Allocate(budget_, bytes);
    std::memset(values.data(), 0, bytes);
  }
  size_t output = 0;
  std::array<int16_t, 256> unpacked;
  for (uint32_t begin = 0; begin < count;) {
    const int n = std::min<uint32_t>(count - begin, unpacked.size());
    const int present = ReadLevels(n, levels);
    if (!boolean_rle_) {
      if (uint64_t(boolean_offset_) + present > uint64_t(plain_bytes_) * 8)
        Invalid("truncated Parquet PLAIN Boolean values");
    } else {
      indices_.Read(std::span(unpacked).first(present));
    }
    int consumed = 0;
    for (int i = 0; i < n; ++i) {
      const bool valid = present == n || levels[i];
      const int index = consumed;
      consumed += valid;
      if (selection && (output == output_rows || (*selection)[output] != begin + i)) continue;
      const auto mask = std::byte(1U << (output % 8));
      if (valid) {
        const auto bit = boolean_offset_ + index;
        if (boolean_rle_ ? unpacked[index] : ((plain_[bit / 8] >> (bit % 8)) & 1))
          values.data()[output / 8] |= mask;
      } else {
        if (!validity.size()) {
          validity = MutableBuffer::Allocate(budget_, bytes);
          std::memset(validity.data(), 0xff, bytes);
        }
        validity.data()[output / 8] &= ~mask;
      }
      ++output;
    }
    boolean_offset_ += present;
    page_left_ -= n;
    begin += n;
  }
  rows_left_ -= count;
  if (!page_left_) CheckBooleansEnd();
  return {std::move(values).Freeze(), std::move(validity).Freeze()};
}

void ColumnReader::CheckBooleansEnd() const {
  if (expected_booleans_ >= 0 && boolean_offset_ != uint32_t(expected_booleans_))
    Invalid("Parquet Boolean count disagrees with V2 null count");
  if (boolean_rle_ ? !indices_.finished() : (boolean_offset_ + 7) / 8 != uint32_t(plain_bytes_))
    Invalid("excess Parquet Boolean values");
}

void ColumnReader::CheckPageEnd() const {
  if (type_ == Type::Boolean) return CheckBooleansEnd();
  if (delta_active_ && delta_.remaining()) Invalid("Parquet delta count disagrees with definition levels");
  if (!type_.has_byte_offsets() || dictionary_indices_) return;
  if (plain_strings_) {
    if (!plain_strings_->empty()) Invalid("trailing PLAIN string data");
  } else if (delta_strings_) {
    FinishStringPage(0);
  } else if (string_index_ != string_count_) {
    Invalid("Parquet string count disagrees with definition levels");
  }
}

namespace {
// Of a page with NULLs, all rows are read if at least one of so many is wanted.
constexpr uint32_t kReadAllRows = 4;

// A bit for each of at most 64 levels, which are 0 or 1.
uint64_t LevelBits(const int16_t* levels, size_t count) {
  uint64_t bits = 0;
  size_t i = 0;
  for (; i + 4 <= count; i += 4) {
    uint64_t four;
    std::memcpy(&four, levels + i, sizeof(four));
    // Each factor moves one of the levels to its place in the four highest bits, and no two of the other products meet.
    bits |= (four * 0x1000200040008000) >> 60 << i;
  }
  for (; i < count; ++i) bits |= uint64_t(levels[i]) << i;
  return bits;
}

// The values of the rows that have one lie next to each other in front. This moves each to its row and writes 0 for a NULL. `valid`,
// if there is one, gets a bit for each row that has a value. It begins with the last row, since no value has to go forward to its
// place. There is no branch for each row, because nobody can guess where a few NULLs are.
template <class Word>
void SpreadValues(Word* values, size_t present, std::span<const int16_t> levels, std::byte* valid = nullptr) {
  using Part = std::conditional_t<sizeof(Word) == 1, uint8_t, std::conditional_t<sizeof(Word) == 2, uint16_t,
               std::conditional_t<sizeof(Word) == 4, uint32_t, uint64_t>>>;
  // A NULL also reads the place behind the last value, which nobody has written yet.
  if (present < levels.size()) values[present] = Word{};
  for (size_t end = levels.size(); end;) {
    const size_t begin = (end - 1) / 64 * 64, rows = end - begin;
    const auto bits = LevelBits(levels.data() + begin, rows);
    if (valid) std::memcpy(valid + begin / 8, &bits, (rows + 7) / 8);
    auto* const to = values + begin;
    if (bits == UINT64_MAX >> (64 - rows)) {
      present -= rows;
      std::memmove(to, values + present, rows * sizeof(Word));
    } else if (!bits) {
      std::memset(to, 0, rows * sizeof(Word));
    } else {
      for (size_t i = rows; i-- > 0;) {
        const auto is = bits >> i & 1;
        present -= is;
        std::array<Part, sizeof(Word) / sizeof(Part)> parts;
        std::memcpy(&parts, values + present, sizeof(Word));
        for (auto& part : parts) part &= static_cast<Part>(uint64_t{0} - is);
        std::memcpy(to + i, &parts, sizeof(Word));
      }
    }
    end = begin;
  }
}
}  // namespace

template <class Word>
Column ColumnReader::ReadTyped(uint32_t count, std::pmr::vector<int16_t>& levels, ReadBuffers& buffers) {
  if (!count || count > rows_left_ || count > page_left_) Invalid("invalid Parquet read count");
  if (borrowed_ && (!nullable_ || (page_levels_ ? CanBorrow(count) : definitions_.SkipValues(count)))) {
    const auto bytes = std::size_t(count) * sizeof(Word);
    if (bytes > static_cast<std::size_t>(plain_bytes_)) Invalid("truncated Parquet PLAIN values");
    auto values = page_.Slice(reinterpret_cast<const std::byte*>(plain_) - page_.data(), bytes);
    plain_ += bytes;
    plain_bytes_ -= bytes;
    page_left_ -= count;
    rows_left_ -= count;
    return {std::move(values), {}, 0, PrivateWidth()};
  }
  auto values = buffers.values.size() ? std::move(buffers.values) :
      MutableBuffer::Allocate(budget_, std::size_t(count) * sizeof(Word));
  auto* decoded = reinterpret_cast<Word*>(values.data());
  const int present = ReadLevels(count, levels);
  const bool has_nulls = present != static_cast<int>(count);
  MutableBuffer validity;
  std::byte* valid = nullptr;
  if (has_nulls) {
    validity = buffers.validity.size() ? std::move(buffers.validity) :
        MutableBuffer::Allocate(budget_, (count + 7) / 8);
    valid = validity.data();
  }
  ReadValues(decoded, present);
  CheckDecimals(decoded, present);
  if (has_nulls) SpreadValues(decoded, present, levels, valid);
  if (delta_active_ && page_left_ == count && delta_.remaining())
    Invalid("Parquet delta count disagrees with definition levels");
  page_left_ -= count;
  rows_left_ -= count;
  return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, PrivateWidth()};
}

void ColumnReader::SkipFilterRows(uint32_t count, std::pmr::vector<int16_t>& levels,
                                  std::pmr::vector<uint32_t>& indices) {
  // Only a whole excluded page is opaque. Validate lengths and dictionary
  // IDs even in rejected portions of a page we needed for a predicate.
  if (skipped_page_) Skip(count, levels, indices);
  else ReadSelected(count, {}, levels, indices);
}

void ColumnReader::Skip(uint32_t count, std::pmr::vector<int16_t>& levels,
                        std::pmr::vector<uint32_t>& indices) {
  if (assembled_) {
    if (count > page_left_) Invalid("invalid nested Parquet read count");
    nested_offset_ += count;
    rows_left_ -= count;
    page_left_ -= count;
    return;
  }
  // The end of a page of a nested column is checked, so its last values must be passed. See Prepare().
  if (CanSkipUnread(count) && !page_levels_) {
    rows_left_ -= count;
    page_left_ -= count;
    return;
  }
  if (dictionary_indices_) {
    indices_.Skip(ReadLevels(count, levels));
    rows_left_ -= count;
    page_left_ -= count;
    return;
  }
  ReadSelected(count, {}, levels, indices);
}

Column ColumnReader::ReadSelected(uint32_t count, std::span<const uint32_t> selection,
    std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices) {
  if (selection.size() == count || constant()) return Read(count, levels);
  if (assembled_) return GatherColumn(budget_, {"", type_}, Read(count, levels), selection);
  if (type_ == Type::Boolean) return ReadBooleans(count, levels, selection);
  if (type_.has_byte_offsets())
    return CheckText(ReadStrings(count, levels, selection), selection.size());
  switch (StorageWidth()) {
    case 4: {
      auto result = ReadSelectedTyped<int32_t>(count, selection, levels, indices);
      if (type_.integer_bits() && type_.integer_bits() < 32) return PackNarrow(std::move(result), selection.size());
      return result;
    }
    case 8: return ReadSelectedTyped<int64_t>(count, selection, levels, indices);
    default: return ReadSelectedTyped<Int128>(count, selection, levels, indices);
  }
}

Column ColumnReader::ReadSpread(uint32_t count, std::span<const uint32_t> rows,
    std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices) {
  if (rows.size() == count) return Read(count, levels);
  Column text;
  if (rows.empty()) Skip(count, levels, indices);
  else text = ReadSelected(count, rows, levels, indices);
  const auto spread = [&]<class Offset>() {
    auto offsets = MutableBuffer::Allocate(budget_, (size_t{count} + 1) * sizeof(Offset));
    auto* out = reinterpret_cast<Offset*>(offsets.data());
    size_t next = 0;
    for (uint32_t row = 0; row <= count; ++row) {
      out[row] = rows.empty() ? 0 : static_cast<Offset>(StringOffset(text, text.offset + next));
      next += next < rows.size() && rows[next] == row;
    }
    return std::move(offsets).Freeze();
  };
  const auto width = type_.offset_width();
  MutableBuffer validity;
  if (text.validity.size()) {
    validity = MutableBuffer::Allocate(budget_, (size_t{count} + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      const auto at = text.offset + i;
      const auto valid = text.validity.data()[at / 8] >> (at % 8) & std::byte{1};
      validity.data()[rows[i] / 8] |= valid << (rows[i] % 8);
    }
  }
  return {text.values, std::move(validity).Freeze(), 0, 0,
          width == 8 ? spread.template operator()<int64_t>() : spread.template operator()<int32_t>(), static_cast<uint8_t>(width)};
}

template <class Word>
Column ColumnReader::ReadSelectedTyped(uint32_t count, std::span<const uint32_t> selection,
    std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices) {
  if (!count || count > rows_left_ || count > page_left_) Invalid("invalid Parquet read count");
  // Selection comes from the filter kernel: ascending, unique, and within count.
  MutableBuffer values;
  if (!selection.empty()) values = MutableBuffer::Allocate(budget_, selection.size() * sizeof(Word));
  auto* decoded = reinterpret_cast<Word*>(values.data());
  const int present = ReadLevels(count, levels);
  const bool has_nulls = present != static_cast<int>(count);
  MutableBuffer validity;
  std::byte* valid_bits = nullptr;
  if (has_nulls && !selection.empty()) {
    validity = MutableBuffer::Allocate(budget_, (selection.size() + 7) / 8);
    valid_bits = validity.data();
    std::memset(valid_bits, 0, validity.size());
  }
  // To read all rows and to leave some out takes less time than to look for the value of each row, unless most rows are left out. It
  // needs memory for all of them, which a query with little left can do without.
  const auto all_bytes = std::size_t(count) * sizeof(Word);
  MutableBuffer all;
  if (has_nulls && !delta_active_ && selection.size() >= count / kReadAllRows && all_bytes <= budget_->state()->Room() / 8) {
    try {
      all = MutableBuffer::Allocate(budget_, all_bytes);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;  // Other queries can have what this one has left.
    }
  }
  if (all.size()) {
    auto* const rows = reinterpret_cast<Word*>(all.data());
    ReadValues(rows, present);
    SpreadValues(rows, present, levels);
    for (size_t begin = 0; begin < selection.size(); begin += 64) {
      const auto some = selection.subspan(begin, std::min<size_t>(64, selection.size() - begin));
      uint64_t bits = 0;
      for (size_t i = 0; i < some.size(); ++i) {
        decoded[begin + i] = rows[some[i]];
        bits |= uint64_t(levels[some[i]]) << i;
      }
      std::memcpy(valid_bits + begin / 8, &bits, (some.size() + 7) / 8);
    }
    CheckDecimals(decoded, selection.size());
    page_left_ -= count;
    rows_left_ -= count;
    return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, PrivateWidth()};
  }
  const std::byte* dictionary = nullptr;
  if (plain_) {
    if (int64_t(present) * encoding_.bytes > plain_bytes_)
      Invalid("truncated Parquet PLAIN values");
  } else if (!delta_active_) {
    dictionary = dictionary_.data();
    if (has_nulls) {
      indices.resize(present);
      ReadIndices(indices);
    }
  }
  uint32_t consumed = 0;
  const auto encoding = encoding_;
  VisitDecoder<Word>(encoding, [&](auto decode) {
    if (!has_nulls && !delta_active_) {
      const auto width = encoding.big_endian ? encoding.bytes : sizeof(Word);
      auto* out = decoded;
      if (plain_) {
        const auto* base = reinterpret_cast<const std::byte*>(plain_);
        for (auto row : selection) *out++ = decode(base + size_t(row) * width);
      } else {
        // Without nulls each row maps directly to an ID. Consume the sorted
        // selection a block at a time, checking IDs even after the last match.
        indices.resize(std::min(count, 1024u));
        auto remaining = selection;
        for (uint32_t begin = 0; begin < count;) {
          const auto n = std::min<uint32_t>(count - begin, indices.size());
          auto block = std::span(indices).first(n);
          ReadIndices(block);
          while (!remaining.empty() && remaining.front() < begin + n) {
            const auto id = block[remaining.front() - begin];
            *out++ = decode(dictionary + size_t(id) * width);
            remaining = remaining.subspan(1);
          }
          begin += n;
        }
      }
      return;
    }
    // Rebuilding a delta value needs every value before it, so decode a block
    // at a time and take the selected values from it.
    std::array<std::conditional_t<sizeof(Word) <= 8, Word, int64_t>, 1024> block;
    uint32_t block_begin = 0;
    auto delta_value = [&](uint32_t packed) {
      while (packed >= consumed) {
        const auto n = std::min<uint32_t>(present - consumed, block.size());
        if (packed >= consumed + n) delta_.Skip(n);
        else delta_.Read(std::span(block).first(n));
        block_begin = consumed;
        consumed += n;
      }
      return static_cast<Word>(block[packed - block_begin]);
    };
    std::size_t selected = 0;
    auto gather = [&](uint32_t row, int packed, bool valid) {
      if (selected == selection.size() || selection[selected] != row) return;
      Word value = 0;
      if (valid) {
        if (plain_) value = decode(reinterpret_cast<const std::byte*>(plain_) + std::size_t(packed) * encoding_.bytes);
        else if (delta_active_) value = delta_value(packed);
        else value = decode(dictionary + std::size_t(indices[packed]) * encoding_.bytes);
        if (has_nulls) valid_bits[selected / 8] |= std::byte(1U << (selected % 8));
      }
      decoded[selected++] = value;
    };
    if (selected < selection.size() && selection[selected] < count) {
      if (has_nulls) {
        // First the place of the value of each row, for some rows at a time. Then the loop over the selected rows has no branch
        // for the others.
        std::array<int, 64> places;
        int packed = 0;
        for (uint32_t begin = 0; begin < count && selected < selection.size(); begin += places.size()) {
          const auto n = std::min<uint32_t>(places.size(), count - begin);
          for (uint32_t i = 0; i < n; ++i) {
            places[i] = packed;
            packed += levels[begin + i];
          }
          while (selected < selection.size() && selection[selected] < begin + n) {
            const auto row = selection[selected];
            gather(row, places[row - begin], levels[row] != 0);
          }
        }
      } else {
        while (selected < selection.size() && selection[selected] < count) {
          const auto row = selection[selected];
          gather(row, row, true);
        }
      }
    }
  });
  if (plain_) {
    plain_ += std::size_t(present) * encoding_.bytes;
    plain_bytes_ -= present * encoding_.bytes;
  } else if (delta_active_) {
    delta_.Skip(present - consumed);
    if (page_left_ == count && delta_.remaining()) Invalid("Parquet delta count disagrees with definition levels");
  }
  CheckDecimals(decoded, selection.size());
  page_left_ -= count;
  rows_left_ -= count;
  return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, PrivateWidth()};
}
}  // namespace quixote::detail::parquet_scan

namespace quixote::detail::parquet_scan {
// DELTA_BYTE_ARRAY values share a prefix with the value before them.
Column ColumnReader::DecodeStringPage(std::span<const uint8_t> data, uint32_t rows) {
  BudgetResource scratch(budget_);
  auto lengths = [&] {
    DeltaDecoder decoder;
    decoder.Reset(data, 32, rows);
    std::pmr::vector<int32_t> result(decoder.remaining(), &scratch);
    decoder.Read(result);
    data = decoder.tail();
    return result;
  };
  const auto prefixes = lengths(), suffixes = lengths();
  string_count_ = suffixes.size();
  if (prefixes.size() != suffixes.size()) Invalid("delta string count mismatch");
  auto decode = [&]<class Offset>() {
    auto offsets = MutableBuffer::Allocate(budget_, CheckedSize(suffixes.size() + 1, sizeof(Offset)));
    auto* ends = reinterpret_cast<Offset*>(offsets.data());
    ends[0] = 0;
    int64_t previous = 0, suffix_bytes = 0;
    for (size_t i = 0; i < suffixes.size(); ++i) {
      const auto prefix = prefixes[i], suffix = suffixes[i];
      if (prefix < 0 || prefix > previous || suffix < 0) Invalid("invalid delta string length");
      previous = int64_t(prefix) + suffix;
      if (previous > INT32_MAX || previous > std::numeric_limits<Offset>::max() - ends[i]) Invalid("delta string offsets overflow");
      ends[i + 1] = ends[i] + previous;
      suffix_bytes += suffix;
    }
    if (uint64_t(suffix_bytes) != data.size()) Invalid("delta string payload size mismatch");
    auto values = MutableBuffer::Allocate(budget_, CheckedSize(static_cast<uint64_t>(ends[suffixes.size()])));
    for (size_t i = 0; i < suffixes.size(); ++i) {
      const auto prefix = prefixes[i];
      if (prefix) std::memcpy(values.data() + ends[i], values.data() + ends[i - 1], prefix);
      if (suffixes[i]) std::memcpy(values.data() + ends[i] + prefix, data.data(), suffixes[i]);
      data = data.subspan(suffixes[i]);
    }
    return Column{std::move(values).Freeze(), {}, 0, 0, std::move(offsets).Freeze(), sizeof(Offset)};
  };
  return type_.offset_width() == 8 ? decode.template operator()<int64_t>() : decode.template operator()<int32_t>();
}

// False only if the filter is known to reject every entry of the dictionary.
bool ColumnReader::MayPassDictionary() const {
  // The entries of a big-endian decimal are not in the layout of a column.
  if (std::endian::native != std::endian::little || dictionary_encoding_.big_endian || dictionary_size_ > max_entries_) return true;
  constexpr uint32_t batch = 4096;
  try {
    Column entries{dictionary_};
    if (type_.id() == TypeId::Decimal128) entries.value_width = dictionary_encoding_.bytes < sizeof(Int128) ? dictionary_encoding_.bytes : 0;
    if (type_.integer_bits() && type_.integer_bits() < 32) entries = PackNarrow(std::move(entries), dictionary_size_);
    BudgetResource resource(budget_);
    KernelScratch scratch(&resource);
    std::pmr::vector<uint32_t> selection(&resource);
    for (uint32_t begin = 0; begin < dictionary_size_; begin += batch)
      if (!SelectRows(scratch, *dictionary_test_, {&entries, 1}, begin, std::min(batch, dictionary_size_ - begin),
                      selection, nullptr).empty()) return true;
  } catch (const EngineError& error) {
    // The entry that failed may belong to no selected row, so test the rows.
    if (error.code() == ErrorCode::Cancelled) throw;
    return true;
  }
  return false;
}

// Decode the next lengths of a delta-length page and return their sum. They are
// valid together: none is negative and all their bytes are in the page, which
// fits an int32_t, so no partial sum can overflow one.
size_t ColumnReader::ReadStringLengths(std::span<int32_t> out) {
  if (out.size() > delta_.remaining()) Invalid("Parquet string count disagrees with definition levels");
  delta_.Read(out);
  uint64_t total = 0;
  int32_t sign = 0;
  for (const auto length : out) {
    total += static_cast<uint32_t>(length);
    sign |= length;
  }
  if (sign < 0) Invalid("invalid delta string length");
  if (total > delta_strings_->size()) Invalid("delta string payload size mismatch");
  return total;
}

void ColumnReader::FinishStringPage(uint32_t count) const {
  if (count != uint32_t(page_left_)) return;
  if (delta_.remaining()) Invalid("Parquet string count disagrees with definition levels");
  if (!delta_strings_->empty()) Invalid("delta string payload size mismatch");
}

template<class Offset>
Column ColumnReader::ReadDeltaStrings(uint32_t count, uint32_t present, std::span<const int16_t> levels,
                                      std::optional<std::span<const uint32_t>> selection) {
  const bool has_nulls = present != count;
  const size_t rows = selection ? selection->size() : count;
  auto offsets = MutableBuffer::Allocate(budget_, (rows + 1) * sizeof(Offset));
  auto* ends = reinterpret_cast<Offset*>(offsets.data());
  ends[0] = 0;
  const auto* input = delta_strings_->data();
  MutableBuffer validity;
  if (has_nulls && rows) {
    validity = MutableBuffer::Allocate(budget_, (rows + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
  }
  auto set_valid = [bits = validity.data()](size_t i) { bits[i / 8] |= std::byte(1U << (i % 8)); };
  size_t bytes;
  if (sizeof(Offset) == 4 && !has_nulls && !selection) {
    const std::span lengths(reinterpret_cast<int32_t*>(ends) + 1, rows);
    bytes = ReadStringLengths(lengths);
    for (size_t i = 0; i < rows; ++i) ends[i + 1] += ends[i];
  } else {
    BudgetResource scratch(budget_);
    std::pmr::vector<int32_t> lengths(present, &scratch);
    bytes = ReadStringLengths(lengths);
    if (selection) {
      // Find each survivor in the page, then copy only those.
      std::pmr::vector<int32_t> starts(rows, &scratch);
      uint32_t row = 0, next = 0;
      int32_t start = 0;
      for (size_t i = 0; i < rows; ++i) {
        for (; row < (*selection)[i]; ++row)
          if (!has_nulls || levels[row]) start += lengths[next++];
        int32_t length = 0;
        starts[i] = start;
        if (!has_nulls || levels[row]) {
          length = lengths[next++];
          if (has_nulls) set_valid(i);
        }
        ++row;
        start += length;
        ends[i + 1] = ends[i] + length;
      }
      auto values = MutableBuffer::Allocate(budget_, ends[rows]);
      auto* out = values.data();
      for (size_t i = 0; i < rows; ++i)
        if (const size_t length = ends[i + 1] - ends[i]) std::memcpy(out + ends[i], input + starts[i], length);
      delta_strings_ = delta_strings_->subspan(bytes);
      return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze(), sizeof(Offset)};
    }
    for (size_t i = 0, next = 0; i < rows; ++i) {
      const bool valid = !has_nulls || levels[i];
      ends[i + 1] = ends[i] + (valid ? lengths[next++] : 0);
      if (has_nulls && valid) set_valid(i);
    }
  }
  // The strings of the batch are adjacent in the page. A slice would keep the
  // whole page in memory for as long as any batch lives, so copy them once.
  const auto start = reinterpret_cast<const std::byte*>(input) - page_.data();
  Buffer values;
  if (bytes) values = Buffer::Copy(budget_, {page_.data() + start, bytes});
  delta_strings_ = delta_strings_->subspan(bytes);
  return {std::move(values), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze(), sizeof(Offset)};
}

// Offsets, if given, receives rows + 1 page positions. A null row is empty.
void ColumnReader::FilterDeltaStrings(uint32_t rows, uint32_t present, std::span<const int16_t> levels,
                                      std::span<uint64_t> matches, uint32_t* offsets) {
  const auto& first = string_filters_.front();
  const bool single = string_filters_.size() == 1, has_nulls = present != rows;
  const auto require_empty = single ? first.require_empty : std::nullopt;
  const bool literal = single && first.search && first.literals.rest.find_first_not_of('%') == std::string_view::npos;
  const auto* page = reinterpret_cast<const char*>(page_.data());
  std::array<int32_t, 64> lengths;
  std::array<uint32_t, 65> scratch;
  for (uint32_t i = 0; i < rows; i += 64) {
    const auto lanes = std::min(64u, rows - i);
    auto* starts = offsets ? offsets + i : scratch.data();
    uint64_t valid = UINT64_MAX >> (64 - lanes);
    if (has_nulls)
      for (uint32_t lane = 0; lane < lanes; ++lane)
        if (!levels[i + lane]) valid &= ~(uint64_t{1} << lane);
    const auto bytes = ReadStringLengths(std::span(lengths).first(std::popcount(valid)));
    uint32_t start = reinterpret_cast<const char*>(delta_strings_->data()) - page;
    uint64_t empty = 0;
    for (uint32_t lane = 0, next = 0; lane < lanes; ++lane) {
      starts[lane] = start;
      const auto length = (valid >> lane) & 1 ? lengths[next++] : 0;
      empty |= uint64_t(!length) << lane;
      start += length;
    }
    starts[lanes] = start;
    delta_strings_ = delta_strings_->subspan(bytes);
    auto& word = matches[i / 64];
    word &= valid;
    if (!word) continue;
    if (require_empty) {
      word &= *require_empty ? empty : ~empty;
    } else if (literal) {
      word &= LiteralMask({page, start}, {starts, lanes}, first, 0);
    } else {
      for (auto left = word; left; left &= left - 1) {
        const auto lane = std::countr_zero(left);
        const std::string_view text(page + starts[lane], starts[lane + 1] - starts[lane]);
        if (!std::ranges::all_of(string_filters_, [text](const auto& p) { return p.Matches(text); }))
          word &= ~(uint64_t{1} << lane);
      }
    }
  }
  FinishStringPage(rows);
}

void ColumnReader::InvalidText() const {
  throw EngineError(ErrorCode::Invalid, "Parquet column \"" + std::string(name_) + "\" has a string that is not valid UTF-8, in file \"" +
                                        std::string(file_) + "\"");
}

void ColumnReader::CheckDictionaryText(std::span<const uint8_t> entries) const {
  // Whoever decodes the entries reports a count that does not fit the page.
  if (dictionary_size_ > entries.size() / 4) return;
  std::array<uint32_t, 64> starts;
  auto rest = entries;
  for (uint32_t left = dictionary_size_; left && !rest.empty();) {
    uint32_t n = 0;
    for (; n < starts.size() && left && !rest.empty(); ++n, --left) {
      starts[n] = static_cast<uint32_t>(entries.size() - rest.size());
      TakePlainString(rest);
    }
    if (!ValidPlainStrings(entries.data(), starts.data(), n, entries.size() - rest.size(), entries.size())) InvalidText();
  }
}

// Every string that leaves the reader passes here or comes from a dictionary,
// which was checked before. A filter or a length that works on the page itself
// reads text without a check, which would cost it 10 to 20 percent.
Column ColumnReader::CheckText(Column strings, size_t rows) const {
  if (!type_.is_text() || dictionary_indices_) return strings;
  const auto* values = reinterpret_cast<const uint8_t*>(strings.values.data());
  // Look at the bytes and then at the boundaries while a block is in the cache.
  auto check = [&](const auto* ends) {
    for (size_t i = 0; i < rows; i += 64)
      if (!ValidStrings(values, ends + i, std::min<size_t>(64, rows - i), strings.values.size())) InvalidText();
  };
  if (type_.offset_width() == 8) check(reinterpret_cast<const int64_t*>(strings.offsets.data()));
  else check(reinterpret_cast<const int32_t*>(strings.offsets.data()));
  return strings;
}

void ColumnReader::FilterDictionary(std::span<const uint8_t> entries) {
  if (dictionary_size_ > entries.size() / 4) Invalid("invalid PLAIN string count");
  // A filter-only column can discard the entire page once we have the bits.
  // Source positions and the sum of matched lengths fit in the int32_t page.
  const auto* input = entries.data();
  const size_t words = std::max<size_t>(1, (dictionary_size_ + 31) / 32);
  auto bits = MutableBuffer::Allocate(budget_, words * sizeof(uint32_t));
  auto* set = reinterpret_cast<uint32_t*>(bits.data());
  std::fill_n(set, words, 0);
  MutableBuffer offsets, lengths;
  if (project_lengths_) lengths = MutableBuffer::Allocate(budget_, dictionary_size_ * sizeof(int32_t));
  else if (project_strings_) offsets = MutableBuffer::Allocate(budget_, (dictionary_size_ + 1) * sizeof(int32_t));
  auto* sizes = reinterpret_cast<int32_t*>(lengths.data());
  auto* ends = reinterpret_cast<int32_t*>(offsets.data());
  int32_t bytes = 0;
  const auto require_empty = string_filters_.size() == 1 ? string_filters_.front().require_empty : std::nullopt;
  for (uint32_t i = 0; i < dictionary_size_; ++i) {
    const auto start = static_cast<int32_t>(entries.data() - input);
    const auto text = TakePlainString(entries);
    const bool match = require_empty ? text.empty() == *require_empty :
        std::ranges::all_of(string_filters_, [text](const auto& p) { return p.Matches(text); });
    if (match) set[i >> 5] |= 1u << (i & 31);
    if (sizes) sizes[i] = static_cast<int32_t>(text.size());
    if (ends) {
      ends[i] = match ? start : -1;
      if (match) bytes += static_cast<int32_t>(text.size());
    }
  }
  if (!entries.empty()) Invalid("trailing PLAIN string data");
  dictionary_matches_ = std::move(bits).Freeze();
  entries_rejected_ = skip_rejected_ && dictionary_size_ && std::all_of(set, set + words, [](auto word) { return !word; });
  dictionary_lengths_ = std::move(lengths).Freeze();
  shared_dictionary_.reset(), text_of_row_.reset();
  if (ends) string_dictionary_ = CopyPlainStrings<int32_t>(
      budget_, input, std::move(offsets), dictionary_size_, bytes, false);
}

Column ColumnReader::FilterStrings(uint32_t rows, std::pmr::vector<int16_t>& levels, std::span<uint64_t> matches) {
  const uint32_t present = ReadLevels(rows, levels);
  MutableBuffer values;
  if (delta_strings_) {
    if (project_strings_) values = MutableBuffer::Allocate(budget_, (size_t(rows) + 1) * sizeof(uint32_t));
    FilterDeltaStrings(rows, present, levels, matches, reinterpret_cast<uint32_t*>(values.data()));
    page_left_ -= rows;
    rows_left_ -= rows;
    return {std::move(values).Freeze()};
  }
  if (project_strings_ || (dictionary_indices_ && present != rows))
    values = MutableBuffer::Allocate(budget_, rows * sizeof(uint32_t));
  auto* ids = reinterpret_cast<uint32_t*>(values.data());
  if (plain_strings_) {
    const auto predicates = string_filters_;
    const auto& first = predicates.front();
    const auto require_empty = predicates.size() == 1 ? first.require_empty : std::nullopt;
    // Like dictionary IDs, page offsets stay valid until the filter batch is
    // exhausted, even if fetching the payload suspends or splits the batch.
    auto data = *plain_strings_;
    const bool literal = present == rows && predicates.size() == 1 && first.search &&
                         first.literals.rest.find_first_not_of('%') == std::string_view::npos;
    // A filter-only column needs at most 64 offsets for a literal search.
    std::array<uint32_t, 64> scratch;
    for (uint32_t i = 0; i < rows; i += 64) {
      const auto lanes = std::min(64u, rows - i);
      auto* offsets = ids ? ids + i : scratch.data();
      if (present == rows && require_empty) {
        uint64_t word = 0;
        for (uint32_t lane = 0; lane < lanes; ++lane) {
          offsets[lane] = static_cast<uint32_t>(page_.size() - data.size());
          word |= uint64_t(TakePlainString(data).empty() == *require_empty) << lane;
        }
        matches[i / 64] &= word;
        continue;
      }
      if (literal) {
        for (uint32_t lane = 0; lane < lanes; ++lane) {
          offsets[lane] = static_cast<uint32_t>(page_.size() - data.size());
          TakePlainString(data);
        }
        if (!matches[i / 64]) continue;
        const std::string_view page(reinterpret_cast<const char*>(page_.data()), page_.size() - data.size());
        matches[i / 64] &= LiteralMask(page, {offsets, lanes}, first, 4);
        continue;
      }
      uint64_t word = 0;
      for (uint32_t lane = 0; lane < lanes; ++lane) {
        const auto row = i + lane;
        if (present != rows && !levels[row]) continue;
        const auto offset = page_.size() - data.size();
        const auto text = TakePlainString(data);
        const auto bit = uint64_t{1} << lane;
        if ((matches[i / 64] & bit) &&
            std::ranges::all_of(predicates, [text](const auto& p) { return p.Matches(text); })) {
          offsets[lane] = static_cast<uint32_t>(offset);
          word |= bit;
        }
      }
      matches[i / 64] = word;
    }
    if (rows == page_left_ && !data.empty()) Invalid("trailing PLAIN string data");
    plain_strings_ = data;
    page_left_ -= rows;
    rows_left_ -= rows;
    return {std::move(values).Freeze()};
  }
  std::span members(reinterpret_cast<const uint32_t*>(dictionary_matches_.data()),
                    dictionary_matches_.size() / sizeof(uint32_t));
  // A filter-only column with no nulls can discard each block of IDs
  // once its mask is complete. Validate even when earlier predicates failed.
  std::array<uint32_t, 1024> scratch;
  for (uint32_t begin = 0; begin < rows;) {
    const auto n = ids ? rows : std::min<uint32_t>(rows - begin, scratch.size());
    auto* block = ids ? ids : scratch.data();
    ReadIndices({block, ids ? present : n});
    if (present != rows) {
      auto packed = present;
      for (auto i = rows; i-- > 0;) block[i] = levels[i] ? block[--packed] : UINT32_MAX;
    }
    const auto* indices = reinterpret_cast<const std::byte*>(block);
    for (uint32_t i = 0; i < n; i += 64) {
      auto& word = matches[(begin + i) / 64];
      if (word) word &= DictionaryMask(indices + 4*i, std::min(64u, n - i), members);
    }
    begin += n;
  }
  page_left_ -= rows;
  rows_left_ -= rows;
  return project_strings_ ? Column{std::move(values).Freeze()} : Column{};
}

Column ColumnReader::DictionaryEntries(std::span<const uint32_t> ids) const {
  return GatherColumn(budget_, {"", type_}, string_dictionary_, ids);
}

Column ColumnReader::EntriesOfRows(const Column& ids, std::span<const uint32_t> selection, uint32_t count) const {
  const auto* entries = reinterpret_cast<const uint32_t*>(ids.values.data());
  std::vector<bool> selected(count);
  for (const auto row : selection) selected[row] = true;
  return MakeStrings(budget_, count, type_.offset_width(), [&](size_t row) -> StringValue {
    if (!selected[row]) return std::string_view{};
    return entries[row] == UINT32_MAX ? StringValue{} : StringAt(string_dictionary_, entries[row]);
  });
}

Column ColumnReader::GatherStrings(const Column& column, std::span<const uint32_t> selected) {
  const auto* ids = reinterpret_cast<const uint32_t*>(column.values.data()) + column.offset;
  if (delta_strings_)
    return CheckText(MakeStrings(budget_, selected.size(), type_.offset_width(), [&](size_t i) -> StringValue {
      const auto row = selected[i];
      return std::string_view(reinterpret_cast<const char*>(page_.data()) + ids[row], ids[row + 1] - ids[row]);
    }), selected.size());
  if (plain_strings_) {
    // FilterStrings checked every length. The selected rows are distinct,
    // so their combined payload fits in this signed 32-bit page.
    const auto* page = reinterpret_cast<const uint8_t*>(page_.data());
    auto gather = [&]<class Offset>() {
      auto offsets = MutableBuffer::Allocate(budget_, (selected.size() + 1) * sizeof(Offset));
      auto* starts = reinterpret_cast<Offset*>(offsets.data());
      size_t bytes = 0;
      for (size_t i = 0; i < selected.size(); ++i) {
        starts[i] = ids[selected[i]];
        bytes += PlainLength(page + starts[i]);
      }
      return CopyPlainStrings<Offset>(budget_, page, std::move(offsets), selected.size(), bytes, false);
    };
    return CheckText(type_.offset_width() == 8 ? gather.template operator()<int64_t>() : gather.template operator()<int32_t>(),
                     selected.size());
  }
  // A condition on the entries can keep null rows. No other filter does.
  const bool null_rows = entry_filters_ && nullable_ &&
      std::ranges::any_of(selected, [&](auto row) { return ids[row] == UINT32_MAX; });
  if (type_.offset_width() == 8 || null_rows)
    return MakeStrings(budget_, selected.size(), type_.offset_width(), [&](size_t i) -> StringValue {
      const auto id = ids[selected[i]];
      return id == UINT32_MAX ? std::nullopt : StringAt(string_dictionary_, id);
    });
  // Every survivor has a valid ID. Use dictionary offsets directly in both
  // passes so materializing a survivor does not repeat validity checks.
  const auto* offsets = reinterpret_cast<const int32_t*>(string_dictionary_.offsets.data());
  auto ends_buffer = MutableBuffer::Allocate(budget_, (selected.size() + 1) * sizeof(int32_t));
  auto* ends = reinterpret_cast<int32_t*>(ends_buffer.data());
  ends[0] = 0;
  for (size_t i = 0; i < selected.size(); ++i) {
    const auto id = ids[selected[i]];
    const auto length = offsets[id + 1] - offsets[id];
    if (length > INT32_MAX - ends[i]) throw EngineError(ErrorCode::ResourceLimit, "UTF-8 data exceeds 32-bit offsets");
    ends[i + 1] = ends[i] + length;
  }
  auto bytes = MutableBuffer::Allocate(budget_, ends[selected.size()]);
  auto* dest = bytes.data();
  const auto* source = string_dictionary_.values.data();
  for (size_t i = 0; i < selected.size(); ++i) {
    const auto length = ends[i + 1] - ends[i];
    if (length) std::memcpy(dest + ends[i], source + offsets[ids[selected[i]]], length);
  }
  return {std::move(bytes).Freeze(), {}, 0, 0, std::move(ends_buffer).Freeze()};
}

std::atomic<uint64_t>& DictionariesThatStay() {
  static std::atomic<uint64_t> dictionaries{0};
  return dictionaries;
}

// To pass on a dictionary pays if about two of the rows that are read share an entry. How many of the part's rows
// that will be follows from this batch.
bool ColumnReader::EntriesRepeat(uint32_t count, size_t rows) const {
  constexpr uint64_t kRowsPerEntry = 2;
  return kRowsPerEntry * dictionary_size_ * count <= uint64_t(coded_rows_) * rows;
}

// If the rows stay, what counts is the memory: whether the dictionary and the numbers take no more than the texts of these rows in the whole
// part, if each has about `text_of_row` bytes. So if the output gets texts, they take no more than these would have.
bool ColumnReader::NumbersTakeLess(uint32_t count, size_t rows, double text_of_row) const {
  const auto all = static_cast<double>(coded_rows_) * static_cast<double>(rows) / count;
  // Once a batch keeps the dictionary, it takes no more for another one.
  const auto dictionary = shared_dictionary_ ? 0 : static_cast<double>(string_dictionary_.values.size() + string_dictionary_.offsets.size());
  return dictionary + all * sizeof(uint32_t) <= all * (text_of_row + type_.offset_width());
}

// The same for rows whose numbers are known. Under a null is UINT32_MAX.
bool ColumnReader::NumbersTakeLess(uint32_t count, std::span<const uint32_t> numbers) const {
  if (numbers.empty()) return false;
  if (shared_dictionary_) return true;
  uint64_t bytes = 0;
  const auto add = [&](const auto* offsets) {
    for (const auto number : numbers) if (number != UINT32_MAX) bytes += static_cast<uint64_t>(offsets[number + 1] - offsets[number]);
  };
  if (string_dictionary_.offset_width == 8) add(reinterpret_cast<const int64_t*>(string_dictionary_.offsets.data()) + string_dictionary_.offset);
  else add(reinterpret_cast<const int32_t*>(string_dictionary_.offsets.data()) + string_dictionary_.offset);
  return NumbersTakeLess(count, numbers.size(), static_cast<double>(bytes) / static_cast<double>(numbers.size()));
}

bool ColumnReader::PaysCoded(uint32_t count, size_t rows) {
  if (!coded_rows_ || !dictionary_indices_) return false;
  if (!coded_stay_ || !count) return EntriesRepeat(count, rows);
  // The first rows that use the dictionary stand for all. A few long entries that hardly any row has are not in most samples.
  if (!text_of_row_) {
    const auto sample = std::min<uint32_t>(count, kSampledRows);
    text_of_row_ = static_cast<double>(NextTextBytes(sample)) / sample;
  }
  return NumbersTakeLess(count, rows, *text_of_row_);
}

// The output for rows with these numbers. Under a null is UINT32_MAX.
Column ColumnReader::Coded(MutableBuffer numbers, size_t rows, bool has_nulls) {
  auto* out = reinterpret_cast<uint32_t*>(numbers.data());
  MutableBuffer validity;
  if (has_nulls) {
    validity = MutableBuffer::Allocate(budget_, (rows + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
    for (size_t i = 0; i < rows; ++i) {
      if (out[i] == UINT32_MAX) out[i] = 0;
      else validity.data()[i / 8] |= std::byte(1U << (i % 8));
    }
  }
  if (!shared_dictionary_) {
    shared_dictionary_ = NestedColumns::MakeDictionary(budget_, type_, dictionary_size_, string_dictionary_);
    if (coded_stay_) DictionariesThatStay().fetch_add(1, std::memory_order_relaxed);
  }
  Column coded(std::move(numbers).Freeze(), std::move(validity).Freeze());
  coded.children = shared_dictionary_;
  return coded;
}

std::optional<Column> ColumnReader::ReadCoded(uint32_t count, std::optional<std::span<const uint32_t>> selection,
                                              std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices) {
  const size_t rows = selection ? selection->size() : count;
  // If the rows stay, it counts how long their texts are. The first rows of the part can have other ones, and so can those that a condition
  // on another column drops. It is known once the numbers have been read. If even the longest texts would take less, there is no need to.
  if (coded_stay_ ? !coded_rows_ || !dictionary_indices_ || !count || !NumbersTakeLess(count, rows, static_cast<double>(MostTextBytes(1))) : !PaysCoded(count, rows)) return {};
  if (!count || count > rows_left_ || count > page_left_) Invalid("invalid Parquet string row count");
  const uint32_t present = ReadLevels(count, levels);
  const bool has_nulls = present != count;
  auto numbers = MutableBuffer::Allocate(budget_, rows * sizeof(uint32_t));
  auto* out = reinterpret_cast<uint32_t*>(numbers.data());
  if (!has_nulls && rows == count) {
    ReadIndices({out, rows});
  } else {
    indices.resize(present);
    ReadIndices(indices);
    if (!has_nulls) {
      for (size_t i = 0; i < rows; ++i) out[i] = indices[(*selection)[i]];
    } else {
      uint32_t row = 0, next = 0;
      for (size_t i = 0; i < rows; ++i) {
        for (const uint32_t wanted = selection ? (*selection)[i] : i; row < wanted; ++row) next += levels[row];
        out[i] = levels[row++] ? indices[next++] : UINT32_MAX;
      }
    }
  }
  rows_left_ -= count;
  page_left_ -= count;
  if (coded_stay_ && !NumbersTakeLess(count, {out, rows}))
    return MakeStrings(budget_, rows, type_.offset_width(), [&](size_t i) { return out[i] == UINT32_MAX ? StringValue() : StringAt(string_dictionary_, out[i]); });
  return Coded(std::move(numbers), rows, has_nulls);
}

std::optional<Column> ColumnReader::GatherCoded(const Column& column, uint32_t count, std::span<const uint32_t> selected) {
  if (!coded_rows_ || !dictionary_indices_ || (!coded_stay_ && !EntriesRepeat(count, selected.size()))) return {};
  const auto* ids = reinterpret_cast<const uint32_t*>(column.values.data()) + column.offset;
  auto numbers = MutableBuffer::Allocate(budget_, selected.size() * sizeof(uint32_t));
  auto* out = reinterpret_cast<uint32_t*>(numbers.data());
  bool has_nulls = false;
  for (size_t i = 0; i < selected.size(); ++i) {
    out[i] = ids[selected[i]];
    has_nulls |= out[i] == UINT32_MAX;
  }
  // The reader is behind these rows already, and the condition was on the texts.
  if (coded_stay_ && !NumbersTakeLess(count, {out, selected.size()})) return {};
  return Coded(std::move(numbers), selected.size(), has_nulls);
}

Column ColumnReader::GatherLengths(const Column& column, std::span<const uint32_t> selected) const {
  const auto* ids = reinterpret_cast<const uint32_t*>(column.values.data()) + column.offset;
  auto lengths = MutableBuffer::Allocate(budget_, selected.size() * sizeof(int64_t));
  auto* out = reinterpret_cast<int64_t*>(lengths.data());
  if (delta_strings_) {
    // The strings are adjacent, so each ends where the next row's begins.
    for (size_t i = 0; i < selected.size(); ++i) out[i] = ids[selected[i] + 1] - ids[selected[i]];
  } else if (plain_strings_) {
    // FilterStrings checked every length that these offsets point at.
    const auto* page = reinterpret_cast<const uint8_t*>(page_.data());
    for (size_t i = 0; i < selected.size(); ++i) out[i] = PlainLength(page + ids[selected[i]]);
  } else if (entry_filters_) {
    // The filter needed the text of the dictionary, and can keep null rows.
    auto validity = MutableBuffer::Allocate(budget_, (selected.size() + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
    for (size_t i = 0; i < selected.size(); ++i) {
      const auto id = ids[selected[i]];
      const bool valid = id != UINT32_MAX;
      out[i] = valid ? StringOffset(string_dictionary_, id + 1) - StringOffset(string_dictionary_, id) : 0;
      if (valid) validity.data()[i / 8] |= std::byte(1U << (i % 8));
    }
    return {std::move(lengths).Freeze(), std::move(validity).Freeze()};
  } else {
    const auto* sizes = reinterpret_cast<const int32_t*>(dictionary_lengths_.data());
    for (size_t i = 0; i < selected.size(); ++i) out[i] = sizes[ids[selected[i]]];
  }
  return {std::move(lengths).Freeze()};
}

Column ColumnReader::ReadLengths(uint32_t count, std::optional<std::span<const uint32_t>> selection,
                                 std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices) {
  if (!count || count > rows_left_ || count > page_left_) Invalid("invalid Parquet string row count");
  const uint32_t present = ReadLevels(count, levels);
  const bool has_nulls = present != count;
  const size_t rows = selection ? selection->size() : count;
  auto lengths = MutableBuffer::Allocate(budget_, rows * sizeof(int64_t));
  auto* out = reinterpret_cast<int64_t*>(lengths.data());
  MutableBuffer validity;
  if (has_nulls && rows) {
    validity = MutableBuffer::Allocate(budget_, (rows + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
  }
  // Visit every value in order. An unselected PLAIN length still leads to the next one.
  auto visit = [&](auto next) {
    size_t selected = 0;
    for (uint32_t row = 0; row < count; ++row) {
      const bool valid = !has_nulls || levels[row];
      const int64_t length = valid ? next() : 0;
      if (selection && (selected == rows || (*selection)[selected] != row)) continue;
      if (has_nulls && valid) validity.data()[selected / 8] |= std::byte(1U << (selected % 8));
      out[selected++] = length;
    }
    if (selected != rows) Invalid("invalid Parquet string selection");
  };
  if (plain_strings_) {
    auto data = *plain_strings_;
    visit([&] { return static_cast<int64_t>(TakePlainString(data).size()); });
    if (count == page_left_ && !data.empty()) Invalid("trailing PLAIN string data");
    plain_strings_ = data;
  } else if (delta_strings_) {
    indices.resize(present);
    const std::span sizes(reinterpret_cast<int32_t*>(indices.data()), present);
    delta_strings_ = delta_strings_->subspan(ReadStringLengths(sizes));
    FinishStringPage(count);
    if (!has_nulls) {
      for (size_t i = 0; i < rows; ++i) out[i] = sizes[selection ? (*selection)[i] : i];
    } else {
      visit([next = sizes.data()]() mutable { return int64_t{*next++}; });
    }
  } else if (dictionary_indices_) {
    indices.resize(present);
    ReadIndices(indices);
    const auto* sizes = reinterpret_cast<const int32_t*>(dictionary_lengths_.data());
    if (!has_nulls) {
      for (size_t i = 0; i < rows; ++i) out[i] = sizes[indices[selection ? (*selection)[i] : i]];
    } else {
      visit([&, id = indices.data()]() mutable { return int64_t{sizes[*id++]}; });
    }
  } else {
    if (present > string_count_ - string_index_ ||
        (count == page_left_ && present != string_count_ - string_index_))
      Invalid("Parquet string count disagrees with definition levels");
    visit([&] {
      const auto index = string_index_++;
      return StringOffset(strings_, index + 1) - StringOffset(strings_, index);
    });
  }
  rows_left_ -= count;
  page_left_ -= count;
  return {std::move(lengths).Freeze(), std::move(validity).Freeze()};
}

uint32_t ColumnReader::EntryBytes(uint32_t entry) const {
  return static_cast<uint32_t>(StringOffset(string_dictionary_, entry + 1) - StringOffset(string_dictionary_, entry));
}

uint64_t ColumnReader::MostTextBytes(uint32_t rows) {
  // Without a needed row, a page is not loaded. What is here is then from the one before.
  if (!type_.has_byte_offsets() || !page_left_ || skipped_page_) return 0;
  if (dictionary_indices_) {
    if (!longest_entry_) {
      longest_entry_ = 0;
      // Without offsets, only the filter needs the entries.
      for (uint32_t i = 0; string_dictionary_.offsets.size() && i < dictionary_size_; ++i)
        longest_entry_ = std::max(*longest_entry_, EntryBytes(i));
    }
    return uint64_t{rows} * *longest_entry_;
  }
  if (plain_strings_) return plain_strings_->size();
  if (delta_strings_) return delta_strings_->size();
  return string_index_ < string_count_ ? StringOffset(strings_, string_count_) - StringOffset(strings_, string_index_) : 0;
}

uint64_t ColumnReader::NextTextBytes(uint32_t rows) {
  if (!MostTextBytes(rows)) return 0;
  auto left = CountPresent(rows);
  if (auto* count = TextLengthsRead().load(std::memory_order_relaxed)) count->fetch_add(left, std::memory_order_relaxed);
  uint64_t bytes = 0;
  std::array<uint32_t, 256> block;
  if (dictionary_indices_) {
    // Reading the rows checks the numbers.
    for (auto indices = indices_; left;) {
      const auto ids = std::span(block).first(std::min<size_t>(left, block.size()));
      indices.Read(ids);
      for (const auto id : ids)
        if (id < dictionary_size_) bytes += EntryBytes(id);
      left -= ids.size();
    }
  } else if (plain_strings_) {
    for (auto data = *plain_strings_; left; --left) bytes += TakePlainString(data).size();
  } else if (delta_strings_) {
    left = std::min(left, delta_.remaining());
    for (auto lengths = delta_; left;) {
      const auto part = std::span(reinterpret_cast<int32_t*>(block.data()), std::min<size_t>(left, block.size()));
      lengths.Read(part);
      for (const auto length : part) bytes += static_cast<uint32_t>(length);
      left -= part.size();
    }
  } else {
    const auto end = std::min(string_index_ + left, string_count_);
    bytes = StringOffset(strings_, end) - StringOffset(strings_, string_index_);
  }
  return bytes;
}

Column ColumnReader::ReadStrings(uint32_t count, std::pmr::vector<int16_t>& levels,
    std::optional<std::span<const uint32_t>> selection) {
  if (!count || count > rows_left_ || count > page_left_) Invalid("invalid Parquet string row count");
  const auto present = ReadLevels(count, levels);
  const bool has_nulls = static_cast<uint32_t>(present) != count;
  BudgetResource scratch(budget_);
  const size_t rows = selection ? selection->size() : count;
  if (plain_strings_ && !has_nulls && !selection && type_.offset_width() == 4) {
    auto result = DecodeDenseStrings(budget_, *plain_strings_, rows, count == page_left_);
    rows_left_ -= count;
    page_left_ -= count;
    return result;
  }
  if (plain_strings_) {
    auto decode = [&]<class Offset>() {
      auto offsets = MutableBuffer::Allocate(budget_, (rows + 1) * sizeof(Offset));
      auto* starts = reinterpret_cast<Offset*>(offsets.data());
      const auto input = *plain_strings_;
      auto data = input;
      size_t selected = 0, bytes = 0;
      bool nullable = false;
      for (uint32_t row = 0; row < count; ++row) {
        const auto start = input.size() - data.size();
        const bool valid = !has_nulls || levels[row];
        const auto length = valid ? TakePlainString(data).size() : 0;
        if (selection && (selected == rows || (*selection)[selected] != row)) continue;
        starts[selected++] = valid ? static_cast<Offset>(start) : -1;
        nullable |= !valid;
        bytes += length;
      }
      if (selected != rows) Invalid("invalid Parquet string selection");
      if (count == page_left_ && !data.empty()) Invalid("trailing PLAIN string data");
      plain_strings_ = data;
      return CopyPlainStrings<Offset>(budget_, input.data(), std::move(offsets), rows, bytes, nullable);
    };
    auto result = type_.offset_width() == 8 ? decode.template operator()<int64_t>()
                                           : decode.template operator()<int32_t>();
    rows_left_ -= count;
    page_left_ -= count;
    return result;
  }
  if (delta_strings_) {
    auto result = type_.offset_width() == 8 ? ReadDeltaStrings<int64_t>(count, present, levels, selection)
                                            : ReadDeltaStrings<int32_t>(count, present, levels, selection);
    FinishStringPage(count);
    rows_left_ -= count;
    page_left_ -= count;
    return result;
  }
  std::pmr::vector<uint32_t> indices(&scratch);
  if (dictionary_indices_) {
    indices.resize(present);
    ReadIndices(indices);
  } else if (uint32_t(present) > string_count_ - string_index_ ||
             (count == page_left_ && uint32_t(present) != string_count_ - string_index_)) {
    Invalid("Parquet string count disagrees with definition levels");
  }
  const auto& source = dictionary_indices_ ? string_dictionary_ : strings_;
  if (type_.offset_width() == 8) {
    std::pmr::vector<StringValue> values(rows, &scratch);
    size_t next = 0, selected = 0;
    for (uint32_t row = 0; row < count; ++row) {
      const bool valid = !has_nulls || levels[row];
      if (selected < rows && (!selection || (*selection)[selected] == row)) {
        if (valid) values[selected] = StringAt(source, dictionary_indices_ ? indices[next] : string_index_ + next);
        ++selected;
      }
      next += valid;
    }
    if (!dictionary_indices_) string_index_ += present;
    rows_left_ -= count;
    page_left_ -= count;
    return MakeStrings(budget_, rows, 8, [&](size_t i) { return values[i]; });
  }
  const auto* source_offsets = reinterpret_cast<const int32_t*>(source.offsets.data());
  const auto* source_bytes = source.values.data();
  auto offsets = MutableBuffer::Allocate(budget_, (rows + 1) * sizeof(int32_t));
  auto* ends = reinterpret_cast<int32_t*>(offsets.data());
  ends[0] = 0;
  MutableBuffer bytes, validity;
  const auto width = static_cast<size_t>(dictionary_string_width_);
  if (dictionary_indices_ && width == 1 && !has_nulls) {
    bytes = MutableBuffer::Allocate(budget_, rows);
    auto* out = bytes.data();
    for (size_t i = 0; i < rows; ++i) {
      auto row = selection ? (*selection)[i] : i;
      ends[i + 1] = i + 1;
      out[i] = source_bytes[indices[row]];
    }
  } else if (dictionary_indices_ && width > 1 && !has_nulls && rows <= size_t{INT32_MAX} / width) {
    // Entries of one width need no offset lookup: the ID gives the source
    // position and the row gives the destination. The general path below
    // reads two offsets per row and keeps a start for each in scratch.
    bytes = MutableBuffer::Allocate(budget_, rows * width);
    auto* out = bytes.data();
    for (size_t i = 0; i < rows; ++i) {
      const auto row = selection ? (*selection)[i] : i;
      ends[i + 1] = static_cast<int32_t>((i + 1) * width);
      std::memcpy(out + i * width, source_bytes + size_t{indices[row]} * width, width);
    }
  } else {
    // Cache each source byte offset. With no nulls the selected positions
    // strictly increase, so each offset can replace an already consumed ID.
    std::pmr::vector<uint32_t> scratch_starts(&scratch);
    const bool reuse_ids = dictionary_indices_ && !has_nulls;
    if (!reuse_ids) scratch_starts.resize(rows);
    auto* starts = reuse_ids ? indices.data() : scratch_starts.data();
    if (has_nulls && rows) {
      validity = MutableBuffer::Allocate(budget_, (rows + 7) / 8);
      std::memset(validity.data(), 0, validity.size());
    }
    auto* valid = validity.data();
    uint32_t next = 0, row = 0;
    int32_t total = 0;
    for (size_t i = 0; i < rows; ++i) {
      const auto wanted = selection ? (*selection)[i] : i;
      ends[i] = total;
      if (has_nulls) {
        while (row < wanted) next += levels[row++];
        if (!levels[row++]) continue;
        valid[i/8] |= std::byte(1U << (i%8));
      } else next = wanted;
      auto slot = dictionary_indices_ ? indices[next] : string_index_ + next;
      ++next;
      const auto start = source_offsets[slot];
      const auto length = source_offsets[slot + 1] - start;
      if (length > INT32_MAX - total)
        throw EngineError(ErrorCode::ResourceLimit, "UTF-8 data exceeds 32-bit offsets");
      starts[i] = start;
      total += length;
    }
    ends[rows] = total;
    bytes = MutableBuffer::Allocate(budget_, total);
    auto* out = bytes.data();
    for (size_t i = 0; i < rows; ++i) {
      auto length = ends[i + 1] - ends[i];
      if (length) std::memcpy(out + ends[i], source_bytes + starts[i], length);
    }
  }
  if (!dictionary_indices_) string_index_ += present;
  rows_left_ -= count;
  page_left_ -= count;
  return {std::move(bytes).Freeze(), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze()};
}
}  // namespace quixote::detail::parquet_scan
