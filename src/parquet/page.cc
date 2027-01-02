// SPDX-License-Identifier: MIT
#include "page.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <utility>
#include <vector>
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"
#include "vendor/parquet/parquet_types.h"
#include "quixote/error.h"

namespace quixote::detail::parquet_scan {
namespace {
constexpr std::size_t kMaxHeader = 16 << 20;
namespace thrift = quixote_thrift::thrift;
using Transport = thrift::transport::TMemoryBuffer;
using Compact = thrift::protocol::TCompactProtocolT<Transport>;
using TransportError = thrift::transport::TTransportException;
using ProtocolError = thrift::protocol::TProtocolException;
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

// Page statistics are not consumed by this reader. Let Thrift decode framing,
// but skip binary fields without allocating strings proportional to their size.
class HeaderProtocol : public Compact {
 public:
  explicit HeaderProtocol(std::shared_ptr<Transport> input)
      : Compact(input, kMaxHeader, 1000000), input_(std::move(input)) {}
  uint32_t readBinary(std::string&) {
    int32_t size;
    const auto prefix = readVarint32(size);
    if (size < 0) throw ProtocolError(ProtocolError::NEGATIVE_SIZE);
    if (size > kMaxHeader) throw ProtocolError(ProtocolError::SIZE_LIMIT);
    if (static_cast<uint32_t>(size) > input_->available_read())
      throw TransportError(TransportError::END_OF_FILE);
    input_->consume(size);
    return prefix + size;
  }
  uint32_t readString(std::string& value) { return readBinary(value); }
  uint32_t skip(thrift::protocol::TType type) { return thrift::protocol::skip(*this, type); }
 private:
  std::shared_ptr<Transport> input_;
};

// Returns the length of the header at the front of `bytes`, or zero if it does not end there.
size_t ReadHeader(std::span<const std::byte> bytes, parquet_format::PageHeader& header) {
  auto input = std::make_shared<Transport>(
      reinterpret_cast<uint8_t*>(const_cast<std::byte*>(bytes.data())), bytes.size(), Transport::OBSERVE);
  HeaderProtocol protocol(input);
  try {
    header.read(&protocol);
  } catch (const TransportError& error) {
    // The only recoverable parser failure is an incomplete input window.
    if (error.getType() != TransportError::END_OF_FILE) Invalid(error.what());
    return 0;
  } catch (const thrift::TException& error) {
    Invalid(error.what());
  }
  return bytes.size() - input->available_read();
}
}

bool FindPages(const File& file, const ColumnRange& column, int64_t rows, int64_t begin, int64_t end, std::span<PageMark> marks,
               std::pmr::vector<PageLocation>& pages) try {
  // Most headers have about 50 bytes. The statistics of long texts can make them much longer, and then more is read, in small steps.
  std::array<std::byte, 1024> usual;
  std::vector<std::byte> larger;
  const auto chunk_end = column.offset + column.length;
  auto offset = column.offset;
  int64_t row = 0;
  auto mark = marks.begin();  // The first one that is not before `row`.
  while (row < end) {
    parquet_format::PageHeader header;
    size_t size = 0;
    for (size_t known = 0; !size;) {
      const auto at = offset + static_cast<int64_t>(known);
      const size_t step = std::min<uint64_t>(known ? File::kSmallRead : usual.size(), std::max<int64_t>(chunk_end - at, 0));
      if (!step || known >= PageInput::kLookahead) return false;
      if (known == usual.size()) larger.assign(usual.begin(), usual.end());
      if (known) larger.resize(known + step);
      const auto to = known ? std::span<std::byte>(larger) : std::span<std::byte>(usual).first(step);
      if (file.ReadAvailable(at, to.subspan(known)) < step) return false;
      known += step;
      size = ReadHeader(to, header);
    }
    const auto length = static_cast<int64_t>(size) + header.compressed_page_size, next = offset + length;
    if (header.compressed_page_size < 0 || header.uncompressed_page_size < 0 || next > chunk_end || length > INT32_MAX) return false;
    int64_t here = 0;
    if (header.type == parquet_format::PageType::DICTIONARY_PAGE) {
      if (!header.__isset.dictionary_page_header || row) return false;
    } else {
      if (header.type == parquet_format::PageType::DATA_PAGE && header.__isset.data_page_header) here = header.data_page_header.num_values;
      else if (header.type == parquet_format::PageType::DATA_PAGE_V2 && header.__isset.data_page_header_v2 &&
               header.data_page_header_v2.num_rows == header.data_page_header_v2.num_values) here = header.data_page_header_v2.num_rows;
      // A page without rows is allowed, but a reader that has the places of its pages takes them one after the other.
      if (here <= 0 || here > rows - row) return false;
    }
    for (; mark != marks.end() && mark->row < row + here; ++mark) mark->Set(offset, row);
    if (here && (!row || row + here > begin)) pages.push_back({offset, row, static_cast<int32_t>(length), static_cast<int32_t>(here)});
    const bool first = here && !row;
    row += here;
    offset = next;
    if (!first) continue;
    // Page 0 is known, and with it where the dictionary ends. The marks from here on are not in it.
    for (auto known = marks.end(); known != mark;) {
      if ((--known)->row > begin) continue;
      const auto place = known->offset.load(std::memory_order_acquire);
      if (!place) continue;
      offset = place;
      row = known->first_row.load(std::memory_order_relaxed);
      mark = known;
      break;
    }
  }
  if (mark != marks.end() && mark->row == row) mark->Set(offset, row);
  return row < rows || offset == chunk_end;
} catch (const EngineError&) {
  // The reader of these pages finds out, and only if a row needs them.
  return false;
}

PageInput::PageInput(std::shared_ptr<QueryBudget> budget, int64_t offset, int64_t length,
                     uint32_t initial_probe)
    : budget_(std::move(budget)), offset_(offset), remaining_(length), initial_probe_(initial_probe) {}

void PageInput::Request(std::size_t bytes) {
  bytes = std::min<uint64_t>(remaining_, bytes);
  if (bytes <= window_.size()) Invalid("truncated Parquet page");
  prefix_bytes_ = window_.size();
  read_bytes_ = bytes;
}

std::span<std::byte> PageInput::read_buffer() {
  if (!pending_.size()) {
    const auto* prefix = window_.data();
    pending_ = MutableBuffer::TryReuse(budget_, window_, read_bytes_);
    if (!pending_.size()) pending_ = MutableBuffer::Allocate(budget_, read_bytes_);
    if (prefix_bytes_) std::memmove(pending_.data(), prefix, prefix_bytes_);
    window_ = {};
  }
  return {pending_.data() + prefix_bytes_, read_bytes_ - prefix_bytes_};
}

// Only widen a fresh header probe. A partially cached prefix has already
// made progress and follows the ordinary continuation path. A probe for a
// dictionary to put off must not bring all of it. The next probe can widen.
void PageInput::WidenProbe(uint32_t chunk_limit) {
  if (put_off_ || read_bytes_ != kLookahead || prefix_bytes_ || header_bytes_ ||
      remaining_ <= int64_t(kLookahead) || uint64_t(remaining_) > chunk_limit) return;
  pending_ = {};  // A NOWAIT miss can leave an empty destination allocated.
  Request(static_cast<size_t>(remaining_));
}

std::pair<int64_t, int64_t> PageInput::Expected(int64_t most, bool all, int64_t end_row) {
  const auto end = offset_ + read_bytes_;
  if (!all || put_off_ || (skips_ && !expects_all_)) most = std::min(most, in_a_row_);
  auto last = part_end();
  if (!locations_.empty()) {
    const auto next = std::ranges::lower_bound(locations_, end_row, {}, &PageLocation::first_row);
    last = next == locations_.begin() ? end : std::prev(next)->offset + std::prev(next)->size;
  }
  most = std::clamp<int64_t>(last - end, 0, most);
  const auto begin = std::max(read_offset(), expected_);
  expected_ = std::max(expected_, end + most);
  return {begin, std::max<int64_t>(end + most - begin, 0)};
}

void PageInput::CompleteRead() {
  if (pending()) {
    backing_bytes_ = pending_.size();
    window_ = std::move(pending_).Freeze().Slice(0, read_bytes_);
    read_bytes_ = 0;
  }
}

void PageInput::AdvanceRead(std::size_t bytes) {
  if (!pending() || bytes > read_bytes_ - prefix_bytes_)
    throw EngineError(ErrorCode::Internal, "invalid page read completion");
  prefix_bytes_ += bytes;
  if (prefix_bytes_ == read_bytes_) CompleteRead();
}

int64_t PageInput::UseRange(std::span<const PageLocation> pages, int64_t begin, int64_t end) {
  const auto first = std::ranges::upper_bound(pages, begin, {}, &PageLocation::first_row) - 1;
  const auto last = std::ranges::lower_bound(pages, end, {}, &PageLocation::first_row);
  locations_ = {first, last};
  first_data_ = pages.front().offset;
  return first->first_row;
}

bool PageInput::Prepare(uint64_t skip_rows, bool skip_indices) {
  skips_ = skip_rows || skip_indices;
  if (locations_.empty()) return PreparePage(skip_rows, skip_indices);
  const auto& loc = locations_.front();
  if (first_data_ && offset_ == first_data_) offset_ = loc.offset;
  const bool data = offset_ == loc.offset;
  // Bound every read (including lookahead) to the current indexed page. The pages of a range follow each other,
  // so small ones are read together, as in a scan of the whole chunk.
  const auto& last = first_data_ ? locations_.back() : loc;
  remaining_ = data ? last.offset + last.size - offset_ : (first_data_ ? first_data_ : loc.offset) - offset_;
  if (remaining_ <= 0) Invalid("Parquet page index disagrees with data offset");
  if (data && skip_rows >= uint64_t(loc.rows)) {
    page_ = {};
    page_.skipped = true;
    page_.num_values = loc.rows;
    page_bytes_ = loc.size;
    return true;
  }
  if (data && !window_.size()) {
    Request(skip_indices ? std::min<size_t>(loc.size, kLookahead) :
            first_data_ ? std::max<size_t>(loc.size, kLookahead) : loc.size);
    return false;
  }
  if (!PreparePage(skip_rows, skip_indices)) return false;
  if (data) {
    if (page_bytes_ != size_t(loc.size) || page_.num_values != loc.rows ||
        (page_.type != parquet_format::PageType::DATA_PAGE && page_.type != parquet_format::PageType::DATA_PAGE_V2))
      Invalid("Parquet page disagrees with offset index");
  } else if (page_.type != parquet_format::PageType::DICTIONARY_PAGE && page_.type != parquet_format::PageType::INDEX_PAGE) {
    Invalid("unexpected Parquet page before indexed data");
  }
  return true;
}

void PageInput::MoveTo(Position position) {
  offset_ = position.offset;
  remaining_ = position.remaining;
  page_ = std::move(position.page);
  header_bytes_ = position.header_bytes;
  page_bytes_ = position.page_bytes;
  window_ = std::move(position.window);
  backing_bytes_ = position.backing_bytes;
}

bool PageInput::FinishChunk() {
  while (remaining_) {
    if (!PreparePage(0, false, true)) return false;
    Take();
  }
  return true;
}

bool PageInput::PreparePage(uint64_t skip_rows, bool skip_indices, bool trailing) {
  if (pending()) throw EngineError(ErrorCode::Internal, "page input resumed before read completion");
  if (!header_bytes_) {
    if (!window_.size()) {
      Request(std::exchange(initial_probe_, kLookahead));
      return false;
    }
    const auto bytes = std::min(window_.size(), kMaxHeader);
    parquet_format::PageHeader header;
    const auto size = ReadHeader({window_.data(), bytes}, header);
    if (!size) {
      if (bytes == kMaxHeader) Invalid("Parquet page header exceeds size limit");
      Request(std::max(kLookahead, bytes * 2));
      return false;
    }
    header_bytes_ = size;
    if (header.compressed_page_size < 0 || header.uncompressed_page_size < 0)
      Invalid("negative Parquet page size");
    page_bytes_ = header_bytes_ + static_cast<std::size_t>(header.compressed_page_size);
    if (page_bytes_ > static_cast<uint64_t>(remaining_)) Invalid("Parquet page exceeds column range");
    const bool put_off = std::exchange(put_off_, false);
    page_ = {};
    page_.type = header.type;
    page_.uncompressed_size = header.uncompressed_page_size;
    switch (header.type) {
      case parquet_format::PageType::DICTIONARY_PAGE:
        if (!header.__isset.dictionary_page_header) Invalid("missing Parquet dictionary header");
        page_.num_values = header.dictionary_page_header.num_values;
        page_.encoding = header.dictionary_page_header.encoding;
        // One that came along with its header is not worth another read.
        if (put_off && window_.size() < page_bytes_) {
          dictionary_ = Position{offset_, page_bytes_, page_, header_bytes_, page_bytes_};
          dictionary_->page.late = true;
          page_.skipped = true;
        }
        break;
      case parquet_format::PageType::DATA_PAGE:
        if (!header.__isset.data_page_header) Invalid("missing Parquet data header");
        page_.num_values = header.data_page_header.num_values;
        page_.encoding = header.data_page_header.encoding;
        page_.definition_encoding = header.data_page_header.definition_level_encoding;
        page_.repetition_encoding = header.data_page_header.repetition_level_encoding;
        break;
      case parquet_format::PageType::DATA_PAGE_V2: {
        if (!header.__isset.data_page_header_v2) Invalid("missing Parquet V2 data header");
        const auto& v2 = header.data_page_header_v2;
        page_.num_values = v2.num_values;
        page_.encoding = v2.encoding;
        page_.num_rows = v2.num_rows;
        page_.num_nulls = v2.num_nulls;
        page_.definition_bytes = v2.definition_levels_byte_length;
        page_.repetition_bytes = v2.repetition_levels_byte_length;
        page_.compressed = v2.is_compressed;
        break;
      }
      default: break;  // Unknown/index page bodies are skipped by the column cursor.
    }
  }
  // The length was checked against the column range. No decoder uses the
  // opaque index payload, even when it spans several read windows.
  if (page_.type == parquet_format::PageType::INDEX_PAGE) return true;
  if (trailing) Invalid("extra pages after declared Parquet leaf count");
  if (page_.type == parquet_format::PageType::DICTIONARY_PAGE && page_.skipped) return true;
  // Data pages without lists carry their logical row count in the header, and of the others some do. A payload
  // page entirely before the first surviving row needs no body read, nor does
  // one whose indices all point at entries that the filter rejects.
  const bool indices = page_.type != parquet_format::PageType::DICTIONARY_PAGE &&
      (page_.encoding == parquet_format::Encoding::RLE_DICTIONARY ||
       page_.encoding == parquet_format::Encoding::PLAIN_DICTIONARY);
  skip_indices &= indices;
  const bool v2 = page_.type == parquet_format::PageType::DATA_PAGE_V2;
  const bool tells = v2 ? repeated_ ? page_.num_rows < page_.num_values : page_.num_rows == page_.num_values
                        : page_.type == parquet_format::PageType::DATA_PAGE && !repeated_;
  const auto rows = v2 ? page_.num_rows : page_.num_values;
  if (tells && rows > 0 && (skip_indices || uint64_t(rows) <= skip_rows)) {
    page_.skipped = true;
    page_.num_rows = rows;
    return true;
  }
  if (indices && dictionary_) {
    data_page_ = Position{offset_, remaining_, std::move(page_), header_bytes_, page_bytes_,
                          std::move(window_), backing_bytes_};
    MoveTo(*std::exchange(dictionary_, {}));
  }
  if (window_.size() < page_bytes_) {
#if defined(__APPLE__)
    const auto mandatory = page_bytes_ + kLookahead;
    Request(read_ahead_ ? std::max<std::size_t>(mandatory, 512U << 10) : mandatory);
#else
    Request(page_bytes_ + kLookahead);
#endif
    return false;
  }
  return true;
}

Page PageInput::Take() {
  if (!page_.skipped && page_.type != parquet_format::PageType::INDEX_PAGE) {
    page_.data = window_.Slice(header_bytes_, page_bytes_ - header_bytes_);
    page_.backing_bytes = backing_bytes_;
  }
  window_ = window_.size() > page_bytes_ ? window_.Slice(page_bytes_, window_.size() - page_bytes_) : Buffer{};
  if (!locations_.empty() && locations_.front().offset == offset_) locations_ = locations_.subspan(1);
  if (page_.skipped) {
    in_a_row_ = 0;
    skipped_ = true;
    expects_all_ = false;
  } else if (page_.type != parquet_format::PageType::DICTIONARY_PAGE) {
    in_a_row_ += page_bytes_;
  }
  offset_ += page_bytes_;
  remaining_ -= page_bytes_;
  header_bytes_ = page_bytes_ = 0;
  // A zero-sized view would still retain the entire allocation at refill.
  if (!window_.size()) window_ = {};
  auto page = std::move(page_);
  if (data_page_) MoveTo(*std::exchange(data_page_, {}));
  return page;
}
}  // namespace quixote::detail::parquet_scan
