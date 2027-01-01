// SPDX-License-Identifier: MIT
#include "bloom_filter.h"
#include "compact_reader.h"
#include <algorithm>
#include <array>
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
  static constexpr uint32_t kSalt[8] = {
      0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
      0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
  };
  const uint64_t num_blocks = bitset.size() / 32;
  const size_t block = static_cast<size_t>((static_cast<uint64_t>(static_cast<uint32_t>(hash >> 32)) * num_blocks) >> 32);
  const uint32_t key = static_cast<uint32_t>(hash);
  const uint8_t* words = bitset.data() + block * 32;
  for (size_t i = 0; i < 8; ++i) {
    const uint32_t mask = uint32_t{1} << ((key * kSalt[i]) >> 27);
    if ((LoadLE32(words + i * 4) & mask) == 0) return false;
  }
  return true;
}
}  // namespace quixote::detail::parquet_scan
