// SPDX-License-Identifier: MIT
#pragma once
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <unordered_map>
#include "held_bytes.h"
#include "memory.h"

namespace quixote::detail::parquet_scan {
// Hard cap on one serialized Parquet Bloom filter (header + bitset).
inline constexpr int32_t kMaxBloomBytes = 16 << 20;
// Writer defaults and maximum bitset size (8 MiB + header stays below kMaxBloomBytes).
inline constexpr uint32_t kDefaultBloomMaxBytes = 1u << 20;
inline constexpr uint32_t kMaxBloomBitsetBytes = 8u << 20;
inline constexpr double kDefaultBloomRatio = 0.01;
// Bounded prefix read when optional bloom_filter_length is absent.
inline constexpr size_t kBloomHeaderProbeBytes = 256;
// Hard cap on distinct candidates probed per Bloom clause.
inline constexpr size_t kMaxBloomCandidates = 64;

// Original file-local physical type eligible for Bloom filter probing.
enum class BloomType : uint8_t {
  None,
  Int8,
  Int16,
  Int32,
  Int64,
  UInt8,
  UInt16,
  UInt32,
  UInt64,
  Bytes,
};

struct BloomDescriptor {
  int64_t offset = 0;
  int32_t length = 0;
  bool has_length = false;

  bool valid(int64_t footer_start) const noexcept {
    if (offset < 4 || offset >= footer_start) return false;
    const int64_t available = footer_start - offset;
    if (has_length) return length > 0 && length <= kMaxBloomBytes && length <= available;
    return available > 32;  // Must hold at least header + one 32-byte block.
  }
  bool operator==(const BloomDescriptor&) const = default;
};

struct BloomHeader {
  uint32_t header_bytes = 0;
  uint32_t num_bytes = 0;
};

// Parses a Parquet BloomFilterHeader from a bounded prefix, copying into a
// zero-padded stack buffer so CompactReader never reads past the end.
// Returns nullopt on truncation, corruption, or unsupported algorithm/hash/compression.
std::optional<BloomHeader> ParseBloomHeader(std::span<const std::byte> prefix) noexcept;

inline constexpr uint32_t kBloomSalt[8] = {
    0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
    0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
};

inline uint32_t SwapLE32(uint32_t v) noexcept {
  if constexpr (std::endian::native == std::endian::little) return v;
  return ((v & 0x000000ffu) << 24) | ((v & 0x0000ff00u) << 8) |
         ((v & 0x00ff0000u) >> 8) | ((v & 0xff000000u) >> 24);
}

inline uint64_t BloomHashAvalanche(uint64_t h) noexcept {
  constexpr uint64_t kPrime2 = 0xC2B2AE3D27D4EB4FULL;
  constexpr uint64_t kPrime3 = 0x165667B19E3779F9ULL;
  h ^= h >> 33;
  h *= kPrime2;
  h ^= h >> 29;
  h *= kPrime3;
  h ^= h >> 32;
  return h;
}

// xxHash64 (seed 0) of Parquet PLAIN physical encodings. Fixed-width integer forms are
// inlined directly (the little-endian wire value equals the numeric value).
inline uint64_t BloomHashInt32(uint32_t value) noexcept {
  constexpr uint64_t kPrime1 = 0x9E3779B185EBCA87ULL;
  constexpr uint64_t kPrime2 = 0xC2B2AE3D27D4EB4FULL;
  constexpr uint64_t kPrime3 = 0x165667B19E3779F9ULL;
  constexpr uint64_t kPrime5 = 0x27D4EB2F165667C5ULL;
  uint64_t h = kPrime5 + 4;
  h ^= static_cast<uint64_t>(value) * kPrime1;
  h = std::rotl(h, 23) * kPrime2 + kPrime3;
  return BloomHashAvalanche(h);
}

inline uint64_t BloomHashInt64(uint64_t value) noexcept {
  constexpr uint64_t kPrime1 = 0x9E3779B185EBCA87ULL;
  constexpr uint64_t kPrime2 = 0xC2B2AE3D27D4EB4FULL;
  constexpr uint64_t kPrime4 = 0x85EBCA77C2B2AE63ULL;
  constexpr uint64_t kPrime5 = 0x27D4EB2F165667C5ULL;
  uint64_t h = kPrime5 + 8;
  h ^= std::rotl(value * kPrime2, 31) * kPrime1;
  h = std::rotl(h, 27) * kPrime1 + kPrime4;
  return BloomHashAvalanche(h);
}

uint64_t BloomHashBytes(std::string_view value) noexcept;

// Parquet split-block Bloom filter probe. Returns false only when the value is
// definitely absent; invalid bitset lengths conservatively return true.
bool ProbeSplitBlockBloom(std::span<const uint8_t> bitset, uint64_t hash) noexcept;

// Power-of-two bitset size in [32, floor_pow2(max_bytes)] for distinct_values at target_ratio.
uint32_t BloomBitsetBytes(uint64_t distinct_values, double target_ratio, uint32_t max_bytes) noexcept;
// Inserts one 64-bit hash into a split-block Bloom bitset (power-of-two length >= 32).
inline void InsertSplitBlockBloom(std::span<uint8_t> bitset, uint64_t hash) noexcept {
  const uint64_t num_blocks = bitset.size() / 32;
  const size_t block = static_cast<size_t>((static_cast<uint64_t>(static_cast<uint32_t>(hash >> 32)) * num_blocks) >> 32);
  const uint32_t key = static_cast<uint32_t>(hash);
  uint8_t* dst = bitset.data() + block * 32;
  auto set_word = [dst, key](size_t i) noexcept {
    uint32_t w;
    std::memcpy(&w, dst + i * 4, 4);
    const uint32_t mask = uint32_t{1} << ((key * kBloomSalt[i]) >> 27);
    w = SwapLE32(SwapLE32(w) | mask);
    std::memcpy(dst + i * 4, &w, 4);
  };
  set_word(0);
  set_word(1);
  set_word(2);
  set_word(3);
  set_word(4);
  set_word(5);
  set_word(6);
  set_word(7);
}
// Folds a power-of-two split-block Bloom bitset in half in-place while the exact
// false positive probability stays <= target_ratio. Returns the final byte length.
size_t FoldSplitBlockBloom(std::span<uint8_t> bitset, double target_ratio) noexcept;
// Writes a Thrift Compact BloomFilterHeader (BLOCK, XXHASH, UNCOMPRESSED) into `out`.
// Returns the number of bytes written (at most 24).
uint8_t WriteBloomHeader(std::span<std::byte, 24> out, uint32_t num_bytes) noexcept;

// Bounded, thread-safe cache of validated Bloom bitsets shared across wrapper
// views of one file's FooterColumns. Charges kept bytes to MemoryLedger.
class BloomCache {
 public:
  struct Entry {
    std::shared_ptr<const uint8_t[]> bitset;
    uint32_t num_bytes = 0;
    bool unusable = false;
  };

  explicit BloomCache(std::shared_ptr<MemoryLedger> ledger)
      : max_bytes_(ledger && ledger->memory_limit ? std::min<uint64_t>(32ULL << 20, ledger->memory_limit / 8)
                                                  : (32ULL << 20)),
        ledger_(std::move(ledger)) {}

  std::optional<Entry> Find(size_t group, size_t leaf_slot) const {
    std::lock_guard lock(mutex_);
    const auto it = entries_.find(Key(group, leaf_slot));
    return it == entries_.end() ? std::nullopt : std::optional(it->second);
  }

  void Put(size_t group, size_t leaf_slot, std::span<const std::byte> data) {
    if (data.empty() || data.size() > static_cast<size_t>(kMaxBloomBytes)) return;
    const uint32_t num_bytes = static_cast<uint32_t>(data.size());
    const uint64_t cost = kEntryOverhead + num_bytes;
    std::lock_guard lock(mutex_);
    const auto key = Key(group, leaf_slot);
    if (entries_.contains(key) || cost > max_bytes_ || used_bytes_ > max_bytes_ - cost) return;
    if (ledger_ && ledger_->memory_limit) {
      const auto cap = ledger_->memory_limit / 4;
      const auto cur = ledger_->metadata_logical.load(std::memory_order_relaxed);
      if (cost > cap || cur > cap - cost) return;
    }
    std::shared_ptr<uint8_t[]> owned(new uint8_t[num_bytes]);
    std::memcpy(owned.get(), data.data(), num_bytes);
    entries_.emplace(key, Entry{std::shared_ptr<const uint8_t[]>(std::move(owned)), num_bytes, false});
    Grow(cost);
  }

  // See FooterColumns::CountIn.
  void CountIn(std::shared_ptr<HeldBytes> held) {
    std::lock_guard lock(mutex_);
    held->Add(used_bytes_);
    held_ = std::move(held);
  }

  void PutUnusable(size_t group, size_t leaf_slot) {
    const uint64_t cost = kEntryOverhead;
    std::lock_guard lock(mutex_);
    const auto key = Key(group, leaf_slot);
    if (entries_.contains(key) || cost > max_bytes_ || used_bytes_ > max_bytes_ - cost) return;
    entries_.emplace(key, Entry{{}, 0, true});
    Grow(cost);
  }

 private:
  void Grow(uint64_t cost) {
    used_bytes_ += cost;
    if (held_) held_->Add(cost);
    if (!ledger_) return;
    if (charge_) charge_->Resize(used_bytes_);
    else charge_.emplace(ledger_, used_bytes_);
  }
  static constexpr uint64_t kEntryOverhead = 64;
  static uint64_t Key(size_t group, size_t leaf_slot) noexcept {
    return (static_cast<uint64_t>(group) << 32) | static_cast<uint32_t>(leaf_slot);
  }

  const uint64_t max_bytes_;
  std::shared_ptr<MemoryLedger> ledger_;
  mutable std::mutex mutex_;
  std::unordered_map<uint64_t, Entry> entries_;
  uint64_t used_bytes_ = 0;
  std::shared_ptr<HeldBytes> held_;
  std::optional<MetadataCharge> charge_;
};
}  // namespace quixote::detail::parquet_scan
