// SPDX-License-Identifier: MIT
#pragma once
#include <memory_resource>
#include <span>
#include <vector>
#include "quixote/parquet.h"

namespace quixote::detail::parquet_block {
// Raw Snappy and LZ4_RAW operate on a single page, with no stream framing.
// Keep offsets into the caller's budgeted buffers across scheduling quanta.
class Decoder {
 public:
  void Begin(ParquetCompression codec, std::span<const std::byte> input, std::span<std::byte> output);
  bool Advance(size_t& quantum);
  size_t produced() const { return produced_; }
 private:
  uint32_t ReadLittle(unsigned bytes);
  size_t Lz4Length(size_t nibble);
  void StartLiteral(size_t length);
  void StartCopy(size_t length, size_t distance);
  void SnappyTag();
  void SnappyTags(size_t& quantum);
  void Lz4Sequence();
  void Lz4Sequences(size_t& quantum);
  std::span<const std::byte> input_;
  std::span<std::byte> output_;
  ParquetCompression codec_ = ParquetCompression::Snappy;
  size_t produced_ = 0, remaining_ = 0, distance_ = 0;
  int match_nibble_ = -1;
};

void Encode(ParquetCompression codec, std::span<const std::byte> input,
            std::pmr::vector<uint32_t>& table, std::pmr::vector<std::byte>& output);
}  // namespace quixote::detail::parquet_block
