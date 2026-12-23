// SPDX-License-Identifier: MIT
// Runs twice: with the dispatched kernels and with QUIXOTE_MASKS_PORTABLE.
#include "check.h"
#include "parquet/delta.h"
#include "quixote/error.h"
#include <algorithm>
#include <bit>
#include <cstring>
#include <memory>
#include <random>
#include <vector>

using namespace quixote;
using quixote::detail::parquet_scan::DeltaDecoder;

namespace {
void Varint(std::vector<uint8_t>& out, uint64_t value) {
  while (value > 127) { out.push_back((value & 127) | 128); value >>= 7; }
  out.push_back(value);
}
uint64_t Zigzag(int64_t value) { return (uint64_t(value) << 1) ^ uint64_t(value >> 63); }

template<class Word>
struct Page {
  std::vector<uint8_t> bytes;
  std::vector<Word> values;
};

// Choose packed bits first and sum them here, one bit and one value at a time.
template<class Word>
Page<Word> MakePage(std::mt19937_64& random, uint32_t block, uint32_t minis, uint32_t count,
                    unsigned fixed_width = UINT32_MAX) {
  using Signed = std::make_signed_t<Word>;
  // DuckDB 2.0 can write a 33rd bit for INT32.
  constexpr unsigned max_width = sizeof(Word) == 4 ? 33 : 64;
  Page<Word> page;
  // Such a writer can also need it for the first value and for a minimum.
  const auto varint = [&](Word value) {
    int64_t wire = std::bit_cast<Signed>(value);
    if constexpr (sizeof(Word) == 4)
      if (random() % 2) wire += (wire < 0 ? 1 : -1) * (int64_t{1} << 32);
    Varint(page.bytes, Zigzag(wire));
  };
  Varint(page.bytes, block); Varint(page.bytes, minis); Varint(page.bytes, count);
  Word value = random();
  varint(value);
  if (count) page.values.push_back(value);
  while (page.values.size() < count) {
    const Word minimum = random() % 3 ? random() : 0;
    varint(minimum);
    const auto widths = page.bytes.size();
    page.bytes.resize(widths + minis, 200);  // An unused miniblock can declare any width.
    for (uint32_t mini = 0; mini < minis && page.values.size() < count; ++mini) {
      const unsigned width = fixed_width <= max_width ? fixed_width : random() % (max_width + 1);
      page.bytes[widths + mini] = width;
      const auto start = page.bytes.size();
      page.bytes.resize(start + block / minis * width / 8);
      for (uint32_t i = 0; i < block / minis; ++i) {
        const uint64_t mask = width == 64 ? UINT64_MAX : (uint64_t{1} << width) - 1;
        const uint64_t packed = (i % 5 == 0 ? UINT64_MAX : random()) & mask;
        for (unsigned bit = 0; bit < width; ++bit)
          page.bytes[start + (uint64_t(i) * width + bit) / 8] |= ((packed >> bit) & 1) << ((i * width + bit) % 8);
        if (page.values.size() == count) continue;  // Padding, filled with other bits.
        value = Word(value + minimum + Word(packed));
        page.values.push_back(value);
      }
    }
  }
  return page;
}

// A heap block of the exact size lets AddressSanitizer see any read past the page.
struct Exact {
  explicit Exact(std::span<const uint8_t> source) : data(new uint8_t[source.size()]), size(source.size()) {
    std::ranges::copy(source, data.get());
  }
  std::span<const uint8_t> span() const { return {data.get(), size}; }
  std::unique_ptr<uint8_t[]> data;
  size_t size;
};

template<class Word>
void CheckReads(std::mt19937_64& random, const Page<Word>& page) {
  using Signed = std::make_signed_t<Word>;
  const Exact bytes(page.bytes);
  const auto count = uint32_t(page.values.size());
  for (uint32_t largest : {1u, 9u, 70u, 600u, UINT32_MAX}) {
    DeltaDecoder decoder;
    decoder.Reset(bytes.span(), sizeof(Word) * 8, count);
    for (uint32_t at = 0; at < count;) {
      const auto n = uint32_t(std::min<uint64_t>(count - at, largest == UINT32_MAX ? largest : 1 + random() % largest));
      if (largest != UINT32_MAX && random() % 3 == 0) {
        decoder.Skip(n);
      } else {
        // Guard values catch a kernel that writes past the requested count.
        std::vector<Signed> out(n + 8, 77);
        decoder.Read(std::span(out).first(n));
        for (uint32_t i = 0; i < n; ++i) CHECK(out[i] == std::bit_cast<Signed>(page.values[at + i]));
        for (uint32_t i = n; i < out.size(); ++i) CHECK(out[i] == 77);
      }
      at += n;
      CHECK(decoder.remaining() == count - at);
    }
    CHECK(decoder.tail().empty());
  }
}

template<class Word>
void AllWidthsAndGeometries() {
  std::mt19937_64 random(20261222);
  struct Geometry { uint32_t block, minis; };
  // 128/4 is common; DuckDB writes 2048/8.
  for (auto [block, minis] : {Geometry{128, 4}, {128, 1}, {256, 8}, {2048, 8}}) {
    for (unsigned width = 0; width <= (sizeof(Word) == 4 ? 33 : 64); ++width)
      for (uint32_t count : {block + 38, block + 1})  // The second page ends with its last group.
        CheckReads(random, MakePage<Word>(random, block, minis, count, width));
    for (uint32_t count : {0u, 1u, 2u, 8u, 9u, 33u, block, block + 1, 3 * block + 5})
      for (int repeat = 0; repeat < 8; ++repeat)
        CheckReads(random, MakePage<Word>(random, block, minis, count));
  }
}

template<class Word>
bool Decodes(std::span<const uint8_t> wire, uint32_t count, bool skip) {
  const Exact bytes(wire);
  try {
    DeltaDecoder decoder;
    decoder.Reset(bytes.span(), sizeof(Word) * 8, count);
    std::vector<std::make_signed_t<Word>> out(count);
    if (skip) decoder.Skip(count);
    else decoder.Read(out);
    return true;
  } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::Invalid);
    return false;
  }
}

// Every value area ends with a used miniblock, so any missing byte matters.
template<class Word>
void RejectsDamagedPages() {
  std::mt19937_64 random(7);
  for (unsigned width : {1u, 7u, 13u, 25u, 26u, sizeof(Word) == 4 ? 33u : 61u}) {
    const auto page = MakePage<Word>(random, 128, 4, 129 + 128, width);
    for (bool skip : {false, true}) {
      CHECK(Decodes<Word>(page.bytes, 257, skip));
      for (size_t size = 0; size < page.bytes.size(); ++size)
        CHECK(!Decodes<Word>(std::span(page.bytes).first(size), 257, skip));
      auto wide = page.bytes;
      const auto last_widths = wide.size() - 128 * width / 8 - 4;
      wide[last_widths] = sizeof(Word) == 4 ? 34 : 65;
      wide.resize(wide.size() + 4096);
      CHECK(!Decodes<Word>(wide, 257, skip));
    }
  }
}
}

int main() {
  AllWidthsAndGeometries<uint32_t>();
  AllWidthsAndGeometries<uint64_t>();
  RejectsDamagedPages<uint32_t>();
  RejectsDamagedPages<uint64_t>();
}
