// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <vector>

namespace quixote::detail::parquet_gzip {
// The page buffers outlive every Advance call. Back-references use the decoded
// page as the history window, limited to bytes from the current Gzip member.
class Decoder {
 public:
  void Begin(std::span<const std::byte> input, std::span<std::byte> output);
  // Writes about `quantum` bytes and takes them from it. It can write up to 259 more, two literals and the rest of a copy.
  bool Advance(size_t& quantum);
  size_t produced() const { return produced_; }

 private:
  // What a code stands for. `kind` is a literal, the end of a block, a table for the rest of a longer code with this
  // many bits, or the least length or distance with this many bits to add. 0 is for bits that are no code.
  struct Code {
    static constexpr uint8_t kLiteral = 128, kEnd = 64, kMore = 32, kBase = 16, kCount = 15;
    uint16_t value;
    uint8_t bits;
    uint8_t kind;
  };
  // The codes by their first bits, and behind them a table for each group of longer codes that begin alike. Every such
  // group has at least two of the codes, as Build() takes no tree with gaps that has longer ones.
  template <unsigned kFirstBits, unsigned kCodes, unsigned kMostBits>
  struct Table {
    static constexpr size_t kFirst = size_t{1} << kFirstBits;
    std::array<Code, kFirst + kCodes / 2 * (size_t{1} << (kMostBits - kFirstBits))> codes;
    template <class Meaning>
    void Build(std::span<const uint8_t> lengths, bool may_have_gaps, const Meaning& meaning);
  };
  void Fill();
  void ReturnBytes();
  unsigned Bits(unsigned count);
  template <class T>
  Code Next(const T& table);
  void MemberHeader();
  void BlockHeader();
  void BuildTables(std::span<const uint8_t> literals, std::span<const uint8_t> distances);
  void DynamicTables();
  void EndBlock();
  void Tokens(size_t count);
  void Token();

  enum class Phase { Member, NameComment, Block, Stored, Codes, Trailer, Done };
  Phase phase_;
  std::span<const std::byte> input_;
  std::span<std::byte> output_;
  size_t produced_, member_start_, stored_;
  uint64_t bits_;  // Those of the input that are next, from the lowest one on.
  unsigned flags_, bit_count_;
  bool final_;
  uint32_t crc_, header_crc_;
  Table<11, 286, 15> literals_;
  Table<9, 30, 15> distances_;
};

// Takes all blocks of 16 from `size` bytes, which are at least 64, into a checksum. It leaves 16 bytes that give the same
// if the checksum starts with 0 there.
void FoldCrcPclmul(uint32_t crc, const std::byte* p, size_t size, std::byte* rest) noexcept;

void Encode(std::span<const std::byte> input, std::pmr::vector<uint32_t>& table,
            std::pmr::vector<std::byte>& output);
}  // namespace quixote::detail::parquet_gzip
