// SPDX-License-Identifier: MIT
#include "gzip_codec.h"
#include "quixote/error.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>
#if defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif

namespace quixote::detail::parquet_gzip {
namespace {
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

// Eight tables take in eight bytes at once.
constexpr auto crc_tables = [] {
  std::array<std::array<uint32_t, 256>, 8> tables{};
  for (unsigned i = 0; i < 256; ++i) {
    uint32_t crc = i;
    for (int bit = 0; bit < 8; ++bit) crc = (crc >> 1) ^ ((crc & 1) ? 0xedb88320u : 0);
    tables[0][i] = crc;
  }
  for (unsigned t = 1; t < 8; ++t)
    for (unsigned i = 0; i < 256; ++i) tables[t][i] = (tables[t - 1][i] >> 8) ^ tables[0][tables[t - 1][i] & 255];
  return tables;
}();

uint64_t Load8(const std::byte* p) {
  uint64_t value;
  std::memcpy(&value, p, 8);
  return value;
}

uint32_t UpdateCrc(uint32_t crc, std::span<const std::byte> bytes) {
  auto* p = bytes.data();
  auto size = bytes.size();
#if defined(QUIXOTE_HAS_CRC_PCLMUL)
  if (size >= 64 && __builtin_cpu_supports("pclmul")) {
    std::byte rest[16];
    FoldCrcPclmul(crc, p, size, rest);
    crc = UpdateCrc(0, rest);
    p += size / 16 * 16;
    size %= 16;
  }
#endif
  for (; size >= 8; size -= 8, p += 8) {
#if defined(__ARM_FEATURE_CRC32)
    crc = __crc32d(crc, Load8(p));
#else
    const auto next = Load8(p) ^ crc;
    crc = 0;
    for (unsigned i = 0; i < 8; ++i) crc ^= crc_tables[7 - i][(next >> (8 * i)) & 255];
#endif
  }
  for (; size; --size, ++p) crc = crc_tables[0][(crc ^ uint8_t(*p)) & 255] ^ (crc >> 8);
  return crc;
}

std::span<const std::byte> Take(std::span<const std::byte>& input, size_t count) {
  if (count > input.size()) Invalid("truncated Gzip page");
  const auto bytes = input.first(count);
  input = input.subspan(count);
  return bytes;
}

uint32_t Little(std::span<const std::byte>& input, unsigned count) {
  const auto bytes = Take(input, count);
  uint32_t value = 0;
  for (unsigned i = 0; i < count; ++i) value |= uint32_t(bytes[i]) << (8 * i);
  return value;
}

constexpr unsigned Reverse(unsigned code, unsigned width) {
  unsigned reversed = 0;
  for (unsigned i = 0; i < width; ++i) {
    reversed = (reversed << 1) | (code & 1);
    code >>= 1;
  }
  return reversed;
}

// RFC 1951 section 3.2.5. Indices are the symbol minus 257 for lengths,
// or the symbol itself for distances.
constexpr std::array<unsigned, 29> length_base{
    3,4,5,6,7,8,9,10,11,13,15,17,19,23,27,31,35,43,51,59,67,83,99,115,131,163,195,227,258};
constexpr std::array<unsigned, 29> length_bits{
    0,0,0,0,0,0,0,0,1,1,1,1,2,2,2,2,3,3,3,3,4,4,4,4,5,5,5,5,0};
constexpr std::array<unsigned, 30> distance_base{
    1,2,3,4,5,7,9,13,17,25,33,49,65,97,129,193,257,385,513,769,1025,1537,2049,3073,
    4097,6145,8193,12289,16385,24577};
constexpr std::array<unsigned, 30> distance_bits{
    0,0,0,0,1,1,2,2,3,3,4,4,5,5,6,6,7,7,8,8,9,9,10,10,11,11,12,12,13,13};

constexpr auto fixed_lengths = [] {
  std::array<uint8_t, 288> lengths{};
  lengths.fill(8);
  std::fill(lengths.begin() + 144, lengths.begin() + 256, 9);
  std::fill(lengths.begin() + 256, lengths.begin() + 280, 7);
  return lengths;
}();
}  // namespace

template <unsigned kFirstBits, unsigned kCodes, unsigned kMostBits>
template <class Meaning>
void Decoder::Table<kFirstBits, kCodes, kMostBits>::Build(std::span<const uint8_t> lengths, bool may_have_gaps, const Meaning& meaning) {
  std::array<unsigned, 16> counts{}, next{};
  unsigned max_bits = 0;
  for (unsigned width : lengths) {
    ++counts[width];
    max_bits = std::max(max_bits, width);
  }
  counts[0] = 0;
  // Each unassigned prefix branches in two at the next depth.
  int free = 1;
  for (unsigned width = 1; width <= max_bits; ++width) {
    free = 2 * free - counts[width];
    if (free < 0) Invalid("oversubscribed DEFLATE Huffman tree");
    next[width] = 2 * (next[width - 1] + counts[width - 1]);
  }
  // A singleton data tree has a one-bit code. An unused distance tree can
  // be empty. A code that is missing there has an entry of kind 0.
  if (free && (!may_have_gaps || max_bits > 1)) Invalid("incomplete DEFLATE Huffman tree");
  std::fill_n(codes.begin(), kFirst, Code{});
  const unsigned more_bits = max_bits > kFirstBits ? max_bits - kFirstBits : 0;
  size_t end = kFirst;
  for (unsigned i = 0; i < lengths.size(); ++i) {
    const unsigned width = lengths[i];
    if (!width) continue;
    // Huffman codes arrive MSB first within the LSB-packed bit stream.
    const auto code = Reverse(next[width]++, width);
    auto entry = meaning(i);
    if (width <= kFirstBits) {
      entry.bits = static_cast<uint8_t>(width);
      for (size_t at = code; at < kFirst; at += size_t{1} << width) codes[at] = entry;
      continue;
    }
    auto& first = codes[code & (kFirst - 1)];
    if (!first.kind) {
      first = {static_cast<uint16_t>(end), kFirstBits, static_cast<uint8_t>(Code::kMore | more_bits)};
      end += size_t{1} << more_bits;
    }
    entry.bits = static_cast<uint8_t>(width - kFirstBits);
    for (size_t at = code >> kFirstBits; at < size_t{1} << more_bits; at += size_t{1} << entry.bits) codes[first.value + at] = entry;
  }
}

void Decoder::Fill() {
  while (bit_count_ < 56 && !input_.empty()) {
    bits_ |= uint64_t{uint8_t(input_.front())} << bit_count_;
    bit_count_ += 8;
    input_ = input_.subspan(1);
  }
}

// Whole bytes that no code has used. What comes next begins at a byte.
void Decoder::ReturnBytes() {
  const auto count = bit_count_ / 8;
  input_ = {input_.data() - count, input_.size() + count};
  bits_ = bit_count_ = 0;
}

unsigned Decoder::Bits(unsigned count) {
  if (bit_count_ < count) Fill();
  if (bit_count_ < count) Invalid("truncated Gzip page");
  const auto value = static_cast<unsigned>(bits_ & ((uint64_t{1} << count) - 1));
  bits_ >>= count;
  bit_count_ -= count;
  return value;
}

template <class T>
Decoder::Code Decoder::Next(const T& table) {
  if (bit_count_ < 15) Fill();
  auto code = table.codes[bits_ & (T::kFirst - 1)];
  if (code.kind & Code::kMore) {
    Bits(code.bits);
    code = table.codes[code.value + (bits_ & ((1u << (code.kind & Code::kCount)) - 1))];
  }
  if (!code.kind) Invalid("invalid DEFLATE Huffman code");
  Bits(code.bits);
  return code;
}

void Decoder::BuildTables(std::span<const uint8_t> literals, std::span<const uint8_t> distances) {
  literals_.Build(literals, true, [](unsigned i) -> Code {
    if (i < 256) return {static_cast<uint16_t>(i), 0, Code::kLiteral};
    if (i == 256) return {0, 0, Code::kEnd};
    if (i - 257 >= length_base.size()) return {};
    return {static_cast<uint16_t>(length_base[i - 257]), 0, static_cast<uint8_t>(Code::kBase | length_bits[i - 257])};
  });
  distances_.Build(distances, true, [](unsigned i) -> Code {
    if (i >= distance_base.size()) return {};
    return {static_cast<uint16_t>(distance_base[i]), 0, static_cast<uint8_t>(Code::kBase | distance_bits[i])};
  });
}

void Decoder::DynamicTables() {
  const unsigned literals = 257 + Bits(5);
  const unsigned distances = 1 + Bits(5);
  const unsigned widths = 4 + Bits(4);
  if (literals > 286 || distances > distance_base.size()) Invalid("invalid DEFLATE code count");
  constexpr unsigned order[]{16,17,18,0,8,7,9,6,10,5,11,4,12,3,13,2,14,1,15};
  std::array<uint8_t, 19> alphabet{};
  for (unsigned i = 0; i < widths; ++i) alphabet[order[i]] = Bits(3);
  Table<7, 19, 7> table;
  table.Build(alphabet, false, [](unsigned i) { return Code{static_cast<uint16_t>(i), 0, Code::kLiteral}; });
  std::array<uint8_t, 286 + 30> lengths;
  for (unsigned i = 0; i < literals + distances;) {
    unsigned value = Next(table).value, repeat = 1;
    if (value == 16) {
      if (!i) Invalid("missing previous DEFLATE code length");
      value = lengths[i - 1];
      repeat = 3 + Bits(2);
    } else if (value >= 17) {
      repeat = value == 17 ? 3 + Bits(3) : 11 + Bits(7);
      value = 0;
    }
    if (repeat > literals + distances - i) Invalid("too many DEFLATE code lengths");
    std::fill_n(lengths.begin() + i, repeat, value);
    i += repeat;
  }
  if (!lengths[256]) Invalid("missing DEFLATE end-of-block code");
  BuildTables(std::span(lengths).first(literals), std::span(lengths).subspan(literals, distances));
}

void Decoder::Begin(std::span<const std::byte> input, std::span<std::byte> output) {
  input_ = input;
  output_ = output;
  produced_ = stored_ = 0;
  phase_ = Phase::Member;
}

void Decoder::MemberHeader() {
  const auto start = input_;
  const auto header = Take(input_, 10);
  flags_ = uint8_t(header[3]);
  if (header[0] != std::byte{31} || header[1] != std::byte{139} || header[2] != std::byte{8} ||
      (flags_ & 0xe0)) Invalid("invalid Gzip header");
  if (flags_ & 4) {
    const auto length = Little(input_, 2);
    Take(input_, length);
  }
  header_crc_ = ~uint32_t{0};
  if (flags_ & 2) header_crc_ = UpdateCrc(header_crc_, start.first(start.size() - input_.size()));
  crc_ = ~uint32_t{0};
  member_start_ = produced_;
  bit_count_ = bits_ = 0;
  phase_ = Phase::NameComment;
}

void Decoder::BlockHeader() {
  final_ = Bits(1);
  switch (Bits(2)) {
    case 0: {
      ReturnBytes();
      stored_ = Little(input_, 2);
      if (Little(input_, 2) != (stored_ ^ 65535)) Invalid("invalid DEFLATE stored length");
      if (stored_ > output_.size() - produced_) Invalid("DEFLATE stored block exceeds page");
      phase_ = Phase::Stored;
      return;
    }
    case 1: {
      std::array<uint8_t, 32> distances;
      distances.fill(5);
      BuildTables(fixed_lengths, distances);
      break;
    }
    case 2: DynamicTables(); break;
    default: Invalid("reserved DEFLATE block type");
  }
  phase_ = Phase::Codes;
}

void Decoder::EndBlock() {
  phase_ = final_ ? Phase::Trailer : Phase::Block;
}

// One literal or copy, or the end of the block, with a look at every byte that it needs.
void Decoder::Token() {
  const auto code = Next(literals_);
  if (code.kind & Code::kLiteral) {
    if (produced_ == output_.size()) Invalid("DEFLATE literal exceeds page");
    output_[produced_++] = std::byte(code.value);
  } else if (code.kind & Code::kEnd) {
    EndBlock();
  } else {
    const size_t length = code.value + Bits(code.kind & Code::kCount);
    const auto back = Next(distances_);
    const size_t distance = back.value + Bits(back.kind & Code::kCount);
    if (distance > produced_ - member_start_ || length > output_.size() - produced_) Invalid("invalid DEFLATE back-reference");
    for (size_t i = 0; i < length; ++i, ++produced_) output_[produced_] = output_[produced_ - distance];
  }
}

// Writes the next `count` bytes, and the rest of the last copy, or fewer if the block ends.
void Decoder::Tokens(size_t count) {
  // One turn of the loop loads 8 bytes twice, the second time from up to 7 bytes further on. It writes at most three
  // literals and a copy, which goes up to 15 bytes too far.
  constexpr size_t kInput = 7 + 8, kRoom = 3 + 258 + 15;
  const auto stop = produced_ + std::min(count, output_.size() - produced_);
  do {
    if (input_.size() < kInput || output_.size() - produced_ < kRoom) {
      Token();  // Also with a full output, since the end of the block has to come.
      continue;
    }
    const auto* in = input_.data();
    const auto* const last_in = in + input_.size() - kInput;
    auto* out = output_.data() + produced_;
    auto* const last_out = output_.data() + std::min(stop - 1, output_.size() - kRoom);
    const auto* const member = output_.data() + member_start_;
    auto bits = bits_;
    auto bit_count = bit_count_;
    // At least 56 bits are there afterwards. A length and a distance with all that belongs to them take 48.
    const auto fill = [&] {
      bits |= Load8(in) << bit_count;
      in += (63 - bit_count) / 8;
      bit_count |= 56;
    };
    const auto take = [&](unsigned width) {
      const auto value = static_cast<unsigned>(bits & ((uint64_t{1} << width) - 1));
      bits >>= width;
      bit_count -= width;
      return value;
    };
    const auto first = [&](const auto& table) { return table.codes[bits & (std::remove_cvref_t<decltype(table)>::kFirst - 1)]; };
    const auto rest = [&](const auto& table, Code code) {
      take(code.bits);
      return table.codes[code.value + (bits & ((1u << (code.kind & Code::kCount)) - 1))];
    };
    bool ended = false;
    while (in <= last_in && out <= last_out) {
      fill();
      auto code = first(literals_);
      if (code.kind & Code::kLiteral) {
        take(code.bits);
        *out++ = std::byte(code.value);
        code = first(literals_);
        if (code.kind & Code::kLiteral) {
          take(code.bits);
          *out++ = std::byte(code.value);
          code = first(literals_);
          if (code.kind & Code::kLiteral) {
            take(code.bits);
            *out++ = std::byte(code.value);
            continue;
          }
        }
        fill();
      }
      if (code.kind & Code::kMore) {
        code = rest(literals_, code);
        if (code.kind & Code::kLiteral) {
          take(code.bits);
          *out++ = std::byte(code.value);
          continue;
        }
      }
      if (!(code.kind & Code::kBase)) {
        if (!code.kind) Invalid("invalid DEFLATE Huffman code");
        take(code.bits);
        ended = true;
        break;
      }
      take(code.bits);
      const size_t length = code.value + take(code.kind & Code::kCount);
      auto back = first(distances_);
      if (back.kind & Code::kMore) back = rest(distances_, back);
      if (!back.kind) Invalid("invalid DEFLATE Huffman code");
      take(back.bits);
      const size_t distance = back.value + take(back.kind & Code::kCount);
      if (distance > static_cast<size_t>(out - member)) Invalid("invalid DEFLATE back-reference");
      auto* const end = out + length;
      if (distance >= 16) {
        for (; out < end; out += 16) std::memcpy(out, out - distance, 16);
      } else if (distance >= 8) {
        for (; out < end; out += 8) std::memcpy(out, out - distance, 8);
      } else {
        // The bytes repeat after the distance, and so after a multiple of it that has room for 8.
        const size_t step = (7 + distance) / distance * distance;
        for (size_t i = 0; i < step; ++i) out[i] = (out - distance)[i];
        for (out += step; out < end; out += 8) std::memcpy(out, out - step, 8);
      }
      out = end;
    }
    input_ = {in, input_.data() + input_.size()};
    produced_ = out - output_.data();
    bits_ = bits & ((uint64_t{1} << bit_count) - 1);
    bit_count_ = bit_count;
    if (ended) EndBlock();
  } while (produced_ < stop && phase_ == Phase::Codes);
}

bool Decoder::Advance(size_t& quantum) {
  // The checksum reads the bytes while they are near.
  constexpr size_t kNear = 32768;
  while (quantum && phase_ != Phase::Done) {
    --quantum;  // Charge empty blocks and members as well as emitted bytes.
    const auto charge = [&](size_t cost) { quantum -= std::min(quantum, cost); };
    const auto before = produced_;
    switch (phase_) {
      case Phase::Member: MemberHeader(); break;
      case Phase::NameComment:
        if (flags_ & 24) {
          if (input_.empty()) Invalid("truncated Gzip name or comment");
          const auto part = input_.first(std::min(input_.size(), quantum + 1));
          auto end = std::find(part.begin(), part.end(), std::byte{0});
          size_t size = end - part.begin();
          if (end != part.end()) {
            ++size;
            flags_ &= ~((flags_ & 8) ? 8u : 16u);
          }
          const auto field = Take(input_, size);
          if (flags_ & 2) header_crc_ = UpdateCrc(header_crc_, field);
          charge(size - 1);
        } else {
          if ((flags_ & 2) && Little(input_, 2) != (~header_crc_ & 65535))
            Invalid("Gzip header CRC mismatch");
          phase_ = Phase::Block;
        }
        break;
      case Phase::Block:
        BlockHeader();
        if (phase_ == Phase::Codes) charge(1024);  // It takes about as long to build the tables.
        break;
      case Phase::Stored: {
        const auto bytes = Take(input_, std::min({stored_, quantum + 1, kNear}));
        std::ranges::copy(bytes, output_.begin() + produced_);
        produced_ += bytes.size();
        stored_ -= bytes.size();
        if (!stored_) EndBlock();
        break;
      }
      case Phase::Codes:
        Tokens(std::min(quantum + 1, kNear));
        break;
      case Phase::Trailer:
        ReturnBytes();
        if (Little(input_, 4) != ~crc_) Invalid("Gzip CRC32 mismatch");
        if (Little(input_, 4) != uint32_t(produced_ - member_start_)) Invalid("Gzip ISIZE mismatch");
        if (input_.empty() && produced_ != output_.size()) Invalid("Gzip size disagrees with Parquet page");
        phase_ = input_.empty() ? Phase::Done : Phase::Member;
        break;
      case Phase::Done: break;
    }
    if (const auto written = produced_ - before) {
      crc_ = UpdateCrc(crc_, output_.subspan(before, written));
      charge(written - 1);
    }
  }
  return phase_ == Phase::Done;
}

namespace {
using Bytes = std::pmr::vector<std::byte>;

void AppendLittle(Bytes& out, uint32_t value, unsigned bytes) {
  for (unsigned i = 0; i < bytes; ++i) out.push_back(std::byte(value >> (8 * i)));
}

constexpr auto fixed_codes = [] {
  std::array<unsigned, 288> codes{};
  // First canonical code at each occupied depth (RFC 1951 section 3.2.6).
  std::array<unsigned, 10> next{};
  next[7] = 0;
  next[8] = 48;
  next[9] = 400;
  for (unsigned i = 0; i < codes.size(); ++i) {
    const auto width = fixed_lengths[i];
    codes[i] = Reverse(next[width]++, width);
  }
  return codes;
}();

class BitWriter {
 public:
  explicit BitWriter(Bytes& out) : out_(out) {}
  void Put(unsigned value, unsigned width) {
    bits_ |= value << count_;
    count_ += width;
    while (count_ >= 8) {
      out_.push_back(std::byte(bits_));
      bits_ >>= 8;
      count_ -= 8;
    }
  }
  void Literal(unsigned symbol) { Put(fixed_codes[symbol], fixed_lengths[symbol]); }
  void Match(unsigned length, unsigned distance) {
    const auto l = std::upper_bound(length_base.begin(), length_base.end(), length) - length_base.begin() - 1;
    Literal(257 + l);
    Put(length - length_base[l], length_bits[l]);
    const auto d = std::upper_bound(distance_base.begin(), distance_base.end(), distance) - distance_base.begin() - 1;
    Put(Reverse(d, 5), 5);
    Put(distance - distance_base[d], distance_bits[d]);
  }
  void Finish() {
    Literal(256);
    if (count_) out_.push_back(std::byte(bits_));
  }

 private:
  Bytes& out_;
  unsigned bits_ = 0, count_ = 0;
};

void FixedBlock(std::span<const std::byte> input, std::pmr::vector<uint32_t>& table, Bytes& out) {
  BitWriter bits(out);
  bits.Put(3, 3);  // Final block, fixed Huffman codes.
  const unsigned hash_bits = std::min<unsigned>(15, std::bit_width(input.size()));
  const size_t buckets = size_t{1} << hash_bits;
  constexpr size_t window = 32768;
  if (input.size() >= 3) table.assign(buckets + std::min(window, input.size()), UINT32_MAX);
  auto insert = [&](size_t pos) {
    uint32_t key = uint32_t(input[pos]) | (uint32_t(input[pos + 1]) << 8) | (uint32_t(input[pos + 2]) << 16);
    auto& head = table[(key * 2654435761u) >> (32 - hash_bits)];
    const auto previous = head;
    table[buckets + pos % window] = previous;
    head = static_cast<uint32_t>(pos);
    return previous;
  };
  size_t pos = 0;
  while (input.size() - pos >= 3) {
    const size_t limit = std::min<size_t>(258, input.size() - pos);
    size_t best = 2, distance = 0;
    size_t prev = insert(pos);
    for (unsigned probes = 0; probes < 32 && prev < pos && pos - prev <= window; ++probes) {
      size_t length = 0;
      while (length < limit && input[prev + length] == input[pos + length]) ++length;
      if (length > best) {
        best = length;
        distance = pos - prev;
        if (length == limit) break;
      }
      if (pos - prev == window) break;  // Inserting pos reused this link.
      prev = table[buckets + prev % window];
    }
    if (distance) {
      bits.Match(best, distance);
      const auto end = pos + best;
      for (size_t skipped = pos + 1; skipped < end && input.size() - skipped >= 3; ++skipped)
        insert(skipped);
      pos = end;
    } else {
      bits.Literal(uint8_t(input[pos++]));
    }
  }
  while (pos < input.size()) bits.Literal(uint8_t(input[pos++]));
  bits.Finish();
}

void StoredBlocks(std::span<const std::byte> input, Bytes& out) {
  do {
    const size_t size = std::min<size_t>(input.size(), 65535);
    out.push_back(std::byte(size == input.size()));
    AppendLittle(out, size, 2);
    AppendLittle(out, size ^ 65535u, 2);
    out.insert(out.end(), input.begin(), input.begin() + size);
    input = input.subspan(size);
  } while (!input.empty());
}
}  // namespace

void Encode(std::span<const std::byte> input, std::pmr::vector<uint32_t>& table, Bytes& output) {
  if (input.size() > INT32_MAX)
    throw EngineError(ErrorCode::ResourceLimit, "Gzip input exceeds Parquet page limit");
  constexpr uint8_t header[]{31,139,8,0,0,0,0,0,0,255};
  output.clear();
  for (auto byte : header) output.push_back(std::byte(byte));
  FixedBlock(input, table, output);
  const size_t blocks = std::max<size_t>(1, (input.size() + 65534) / 65535);
  if (output.size() - sizeof(header) > input.size() + 5 * blocks) {
    output.resize(sizeof(header));
    StoredBlocks(input, output);
  }
  AppendLittle(output, ~UpdateCrc(~uint32_t{0}, input), 4);
  AppendLittle(output, input.size(), 4);
}
}  // namespace quixote::detail::parquet_gzip
