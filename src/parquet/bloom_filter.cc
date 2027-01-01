// SPDX-License-Identifier: MIT
#include "bloom_filter.h"
#include "compact_reader.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#define XXH_NAMESPACE ZSTD_
#include "common/xxhash.h"

namespace quixote::detail::parquet_scan {
namespace {
// Reads a single-member empty Thrift union struct expecting only field 1.
bool ReadEmptyUnionField1(CompactReader& in) {
  bool saw_one = false;
  int16_t id = 0;
  for (auto type = in.Field(id); type != CompactReader::Stop; type = in.Field(id)) {
    if (id != 1 || type != CompactReader::Struct || saw_one) return false;
    saw_one = true;
    int16_t inner_id = 0;
    for (auto inner = in.Field(inner_id); inner != CompactReader::Stop; inner = in.Field(inner_id))
      in.Skip(inner, true);
  }
  return saw_one;
}

uint32_t LoadLE32(const uint8_t* p) noexcept {
  return uint32_t(p[0]) | (uint32_t(p[1]) << 8) | (uint32_t(p[2]) << 16) | (uint32_t(p[3]) << 24);
}
void StoreLE32(uint8_t* p, uint32_t v) noexcept {
  p[0] = static_cast<uint8_t>(v);
  p[1] = static_cast<uint8_t>(v >> 8);
  p[2] = static_cast<uint8_t>(v >> 16);
  p[3] = static_cast<uint8_t>(v >> 24);
}
constexpr uint32_t kBloomSalt[8] = {
    0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
    0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
};
}  // namespace

std::optional<BloomHeader> ParseBloomHeader(std::span<const std::byte> prefix) noexcept {
  if (prefix.empty()) return {};
  const size_t n = std::min(prefix.size(), kBloomHeaderProbeBytes);
  std::array<uint8_t, kBloomHeaderProbeBytes + CompactReader::kPadding> padded{};
  std::memcpy(padded.data(), prefix.data(), n);
  try {
    CompactReader in(padded.data(), padded.data() + n);
    int32_t num_bytes = 0;
    unsigned seen = 0;
    int16_t id = 0;
    for (auto type = in.Field(id); type != CompactReader::Stop; type = in.Field(id)) {
      if (id < 1 || id > 4 || (seen & (1u << id))) return {};
      seen |= 1u << id;
      if (id == 1) {
        if (type != CompactReader::I32) return {};
        num_bytes = in.Int32();
      } else {
        if (type != CompactReader::Struct || !ReadEmptyUnionField1(in)) return {};
      }
    }
    if (seen != 0b11110) return {};
    const auto header_bytes = static_cast<uint32_t>(in.position() - padded.data());
    if (!header_bytes || num_bytes < 32 || (num_bytes % 32) != 0 || num_bytes > kMaxBloomBytes) return {};
    if (uint64_t(header_bytes) + static_cast<uint64_t>(num_bytes) > static_cast<uint64_t>(kMaxBloomBytes)) return {};
    return BloomHeader{header_bytes, static_cast<uint32_t>(num_bytes)};
  } catch (const EngineError&) {
    return {};
  }
}

uint64_t BloomHashInt32(uint32_t value) noexcept {
  const uint8_t bytes[4] = {
      static_cast<uint8_t>(value),
      static_cast<uint8_t>(value >> 8),
      static_cast<uint8_t>(value >> 16),
      static_cast<uint8_t>(value >> 24),
  };
  return ZSTD_XXH64(bytes, sizeof(bytes), 0);
}

uint64_t BloomHashInt64(uint64_t value) noexcept {
  const uint8_t bytes[8] = {
      static_cast<uint8_t>(value),
      static_cast<uint8_t>(value >> 8),
      static_cast<uint8_t>(value >> 16),
      static_cast<uint8_t>(value >> 24),
      static_cast<uint8_t>(value >> 32),
      static_cast<uint8_t>(value >> 40),
      static_cast<uint8_t>(value >> 48),
      static_cast<uint8_t>(value >> 56),
  };
  return ZSTD_XXH64(bytes, sizeof(bytes), 0);
}

uint64_t BloomHashBytes(std::string_view value) noexcept {
  return ZSTD_XXH64(value.empty() ? "" : value.data(), value.size(), 0);
}

bool ProbeSplitBlockBloom(std::span<const uint8_t> bitset, uint64_t hash) noexcept {
  if (bitset.size() < 32 || bitset.size() > static_cast<size_t>(kMaxBloomBytes) || (bitset.size() % 32) != 0) return true;
  const uint64_t num_blocks = bitset.size() / 32;
  const size_t block = static_cast<size_t>((static_cast<uint64_t>(static_cast<uint32_t>(hash >> 32)) * num_blocks) >> 32);
  const uint32_t key = static_cast<uint32_t>(hash);
  const uint8_t* words = bitset.data() + block * 32;
  for (size_t i = 0; i < 8; ++i) {
    const uint32_t mask = uint32_t{1} << ((key * kBloomSalt[i]) >> 27);
    if ((LoadLE32(words + i * 4) & mask) == 0) return false;
  }
  return true;
}

uint32_t BloomBitsetBytes(uint64_t distinct_values, double target_ratio, uint32_t max_bytes) noexcept {
  const uint32_t cap = std::bit_floor(std::clamp<uint32_t>(max_bytes, 32u, kMaxBloomBitsetBytes));
  if (!distinct_values) return 32u;
  // 1.25x headroom (-10.0 vs -8.0) covers split-block Poisson occupancy variance at low ratios;
  // FoldSplitBlockBloom folds back down whenever a smaller power of two meets target_ratio.
  const double denom = std::log(-std::expm1(std::log(target_ratio) / 8.0));
  const double raw_bytes = std::ceil((-10.0 * static_cast<double>(distinct_values)) / denom / 8.0);
  if (!std::isfinite(raw_bytes) || raw_bytes >= static_cast<double>(cap)) return cap;
  if (raw_bytes <= 32.0) return 32u;
  return static_cast<uint32_t>(std::bit_ceil(static_cast<uint64_t>(raw_bytes)));
}

void InsertSplitBlockBloom(std::span<uint8_t> bitset, uint64_t hash) noexcept {
  const uint64_t num_blocks = bitset.size() / 32;
  const size_t block = static_cast<size_t>((static_cast<uint64_t>(static_cast<uint32_t>(hash >> 32)) * num_blocks) >> 32);
  const uint32_t key = static_cast<uint32_t>(hash);
  uint8_t* words = bitset.data() + block * 32;
  for (size_t i = 0; i < 8; ++i) {
    const uint32_t mask = uint32_t{1} << ((key * kBloomSalt[i]) >> 27);
    StoreLE32(words + i * 4, LoadLE32(words + i * 4) | mask);
  }
}

size_t FoldSplitBlockBloom(std::span<uint8_t> bitset, double target_ratio) noexcept {
  size_t blocks = bitset.size() / 32;
  while (blocks > 1) {
    const size_t half = blocks / 2;
    double sum = 0.0;
    for (size_t b = 0; b < half; ++b) {
      const uint8_t* lo = bitset.data() + (2 * b) * 32;
      const uint8_t* hi = lo + 32;
      double p = 1.0;
      for (size_t i = 0; i < 8; ++i) {
        uint32_t a, c;
        std::memcpy(&a, lo + i * 4, 4);
        std::memcpy(&c, hi + i * 4, 4);
        p *= static_cast<double>(std::popcount(a | c)) * (1.0 / 32.0);
      }
      sum += p;
    }
    if (sum / static_cast<double>(half) > target_ratio) break;
    for (size_t b = 0; b < half; ++b) {
      uint8_t* dst = bitset.data() + b * 32;
      const uint8_t* lo = bitset.data() + (2 * b) * 32;
      const uint8_t* hi = lo + 32;
      for (size_t i = 0; i < 32; ++i) dst[i] = static_cast<uint8_t>(lo[i] | hi[i]);
    }
    blocks = half;
  }
  return blocks * 32;
}

uint8_t WriteBloomHeader(std::span<std::byte, 24> out, uint32_t num_bytes) noexcept {
  size_t n = 0;
  // Field 1: i32 numBytes (zigzag-encoded varint).
  out[n++] = std::byte{0x15};
  uint32_t zz = num_bytes << 1;
  while (zz >= 0x80u) {
    out[n++] = std::byte(static_cast<uint8_t>((zz & 0x7fu) | 0x80u));
    zz >>= 7;
  }
  out[n++] = std::byte(static_cast<uint8_t>(zz));
  // Field 2: algorithm = BLOCK {1:{}}, Field 3: hash = XXHASH {1:{}}, Field 4: compression = UNCOMPRESSED {1:{}}, Stop.
  static constexpr uint8_t kTail[] = {0x1c, 0x1c, 0x00, 0x00, 0x1c, 0x1c, 0x00, 0x00, 0x1c, 0x1c, 0x00, 0x00, 0x00};
  for (uint8_t b : kTail) out[n++] = std::byte{b};
  return static_cast<uint8_t>(n);
}
}  // namespace quixote::detail::parquet_scan
