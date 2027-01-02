// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <memory_resource>
#include <span>
#include <utility>

struct BrotliDecoderStateStruct;

namespace quixote::detail::parquet_brotli {
// Decode one Brotli stream per page. The page buffers outlive every Advance
// call. The upstream decoder keeps its own window, so it holds memory from the
// resource until the page ends or this object is destroyed.
class Decoder {
 public:
  explicit Decoder(std::shared_ptr<std::pmr::memory_resource> resource) : resource_(std::move(resource)) {}
  ~Decoder() { Reset(); }
  Decoder(const Decoder&) = delete;
  Decoder& operator=(const Decoder&) = delete;
  // After Begin, call Advance until it returns true or throws.
  void Begin(std::span<const std::byte> input, std::span<std::byte> output);
  // Reads at most `quantum` bytes and writes at most `quantum` bytes. The
  // decoder may first fill its window, which RFC 7932 limits to 16 MiB.
  bool Advance(size_t& quantum);
  size_t left() const { return output_.size(); }  // Bytes of the output that are still to come.

 private:
  static void* Allocate(void* opaque, size_t size) noexcept;
  static void Free(void* opaque, void* address) noexcept;
  void Reset() noexcept;
  std::shared_ptr<std::pmr::memory_resource> resource_;
  std::span<const std::byte> input_;
  std::span<std::byte> output_;
  BrotliDecoderStateStruct* state_ = nullptr;
  std::exception_ptr error_;
};

// The most a decoder holds for a valid page of at most `page_bytes`. The window
// is a power of two below twice the page, and growing it keeps the old one
// alive. A block header can ask for 256 of each of the three kinds of prefix
// code, which with the context maps and decoder state stay under 3 MiB.
inline uint64_t WorkspaceBound(uint64_t page_bytes) {
  const uint64_t window = std::min<uint64_t>(16U << 20, 2 * std::clamp<uint64_t>(page_bytes, 1024, 8U << 20));
  return window + window / 2 + (3U << 20);
}
}  // namespace quixote::detail::parquet_brotli
