// SPDX-License-Identifier: MIT
// Gzip pages from random streams, most of them damaged. A second decoder that takes one bit after the other says what is right.
// `gzip_random_test SEED CASES` tries others than the usual ones, and `gzip_random_test SEED CASES CASE` only one of them. It
// builds in a moment without the library, and should have the sanitizers then:
//   g++ -std=c++20 -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all -Iinclude -Isrc -Itests/support
//     tests/native/gzip_random_test.cc src/parquet/gzip_codec.cc src/error.cc
#include "check.h"
#include "parquet/gzip_codec.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace {
using Bytes = std::vector<uint8_t>;

uint32_t Checksum(const uint8_t* p, size_t size) {
  static const auto table = [] {
    std::array<uint32_t, 256> out{};
    for (uint32_t i = 0; i < 256; ++i) {
      out[i] = i;
      for (int bit = 0; bit < 8; ++bit) out[i] = (out[i] >> 1) ^ (out[i] & 1 ? 0xedb88320U : 0);
    }
    return out;
  }();
  uint32_t crc = ~uint32_t{0};
  for (size_t i = 0; i < size; ++i) crc = table[(crc ^ p[i]) & 255] ^ (crc >> 8);
  return ~crc;
}

constexpr unsigned kOrder[] = {16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15};
// The least length of the symbols from 257 on and the least distance of each symbol, each with its number of further bits.
constexpr std::pair<unsigned, unsigned> kLengths[] = {{3, 0}, {4, 0}, {5, 0}, {6, 0}, {7, 0}, {8, 0}, {9, 0}, {10, 0}, {11, 1}, {13, 1},
    {15, 1}, {17, 1}, {19, 2}, {23, 2}, {27, 2}, {31, 2}, {35, 3}, {43, 3}, {51, 3}, {59, 3}, {67, 4}, {83, 4}, {99, 4}, {115, 4},
    {131, 5}, {163, 5}, {195, 5}, {227, 5}, {258, 0}};
constexpr std::pair<unsigned, unsigned> kDistances[] = {{1, 0}, {2, 0}, {3, 0}, {4, 0}, {5, 1}, {7, 1}, {9, 2}, {13, 2}, {17, 3}, {25, 3},
    {33, 4}, {49, 4}, {65, 5}, {97, 5}, {129, 6}, {193, 6}, {257, 7}, {385, 7}, {513, 8}, {769, 8}, {1025, 9}, {1537, 9}, {2049, 10},
    {3073, 10}, {4097, 11}, {6145, 11}, {8193, 12}, {12289, 12}, {16385, 13}, {24577, 13}};

struct Bad {};

// Reads RFC 1951 and 1952 word by word.
class SlowDecoder {
 public:
  // The text, or nothing if the page is damaged or does not have this size. With `repair`, checksums and sizes that do not
  // fit the text are put right, so that a damaged stream can be a good one too, and the text can be smaller.
  static std::optional<Bytes> Run(Bytes& page, size_t size, bool repair) {
    try {
      SlowDecoder decoder(page, size);
      do decoder.Member(repair); while (decoder.at_ != page.size());
      if (decoder.out_.size() != size && !repair) throw Bad();
      return std::move(decoder.out_);
    } catch (Bad) {
      return {};
    }
  }

 private:
  SlowDecoder(Bytes& in, size_t size) : in_(in), size_(size) {}
  unsigned Byte() { if (at_ == in_.size()) throw Bad(); return in_[at_++]; }
  unsigned Bit() {
    if (!bits_) { byte_ = Byte(); bits_ = 8; }
    const unsigned bit = byte_ & 1;
    byte_ >>= 1;
    --bits_;
    return bit;
  }
  unsigned Bits(unsigned count) { unsigned value = 0; for (unsigned i = 0; i < count; ++i) value |= Bit() << i; return value; }
  void Write(uint8_t byte) { if (out_.size() == size_) throw Bad(); out_.push_back(byte); }

  void Member(bool repair) {
    const auto begin = at_;
    if (Byte() != 31 || Byte() != 139 || Byte() != 8) throw Bad();
    const auto flags = Byte();
    if (flags & 0xe0) throw Bad();
    for (int i = 0; i < 6; ++i) Byte();
    if (flags & 4) { unsigned count = Byte(); count |= Byte() << 8; while (count--) Byte(); }
    for (const unsigned flag : {8, 16}) if (flags & flag) while (Byte()) {}
    if (flags & 2) {
      const auto crc = Checksum(in_.data() + begin, at_ - begin);
      if (Byte() != (crc & 255) || Byte() != ((crc >> 8) & 255)) throw Bad();
    }
    first_ = out_.size();
    bits_ = 0;
    bool last;
    do {
      last = Bit();
      const auto kind = Bits(2);
      if (kind == 3) throw Bad();
      if (kind) Codes(kind == 1);
      else Stored();
    } while (!last);
    bits_ = 0;
    if (in_.size() - at_ < 8) throw Bad();
    for (uint32_t value : {Checksum(out_.data() + first_, out_.size() - first_), static_cast<uint32_t>(out_.size() - first_)})
      for (int i = 0; i < 4; ++i, value >>= 8) {
        if (repair) in_[at_] = static_cast<uint8_t>(value);
        if (Byte() != (value & 255)) throw Bad();
      }
  }
  void Stored() {
    bits_ = 0;
    unsigned size = Byte();
    size |= Byte() << 8;
    unsigned other = Byte();
    other |= Byte() << 8;
    if ((size ^ other) != 0xffff) throw Bad();
    while (size--) Write(static_cast<uint8_t>(Byte()));
  }

  // The symbols in the order of their codes.
  struct Tree {
    Tree(const Bytes& widths, bool may_have_gaps) {
      unsigned most = 0;
      int64_t used = 0;
      for (unsigned width = 1; width <= 15; ++width)
        for (unsigned i = 0; i < widths.size(); ++i) if (widths[i] == width) { symbols.push_back(i); ++counts[width]; most = width; used += 32768 >> width; }
      if (used > 32768 || (used < 32768 && (!may_have_gaps || most > 1))) throw Bad();
    }
    std::vector<unsigned> symbols;
    std::array<unsigned, 16> counts{};
  };
  unsigned Symbol(const Tree& tree) {
    unsigned code = 0, first = 0, before = 0;
    for (unsigned width = 1; width <= 15; ++width) {
      code = 2 * code + Bit();
      const auto count = tree.counts[width];
      if (code - first < count) return tree.symbols[before + code - first];
      first = 2 * (first + count);
      before += count;
    }
    throw Bad();
  }
  void Codes(bool fixed) {
    Bytes literals(288, 8), distances(32, 5);
    if (fixed) {
      std::fill_n(literals.begin() + 144, 112, 9);
      std::fill_n(literals.begin() + 256, 24, 7);
    } else {
      const auto literal_count = 257 + Bits(5), distance_count = 1 + Bits(5), width_count = 4 + Bits(4);
      if (literal_count > 286 || distance_count > 30) throw Bad();
      Bytes alphabet(19), widths;
      for (unsigned i = 0; i < width_count; ++i) alphabet[kOrder[i]] = static_cast<uint8_t>(Bits(3));
      const Tree tree(alphabet, false);
      while (widths.size() < literal_count + distance_count) {
        const auto symbol = Symbol(tree);
        if (symbol == 16 && widths.empty()) throw Bad();
        const auto value = symbol < 16 ? symbol : symbol == 16 ? widths.back() : 0;
        widths.insert(widths.end(), symbol < 16 ? 1 : symbol == 16 ? 3 + Bits(2) : symbol == 17 ? 3 + Bits(3) : 11 + Bits(7), static_cast<uint8_t>(value));
      }
      if (widths.size() != literal_count + distance_count || !widths[256]) throw Bad();
      literals.assign(widths.begin(), widths.begin() + literal_count);
      distances.assign(widths.begin() + literal_count, widths.end());
    }
    const Tree literal_tree(literals, true), distance_tree(distances, true);
    for (;;) {
      const auto symbol = Symbol(literal_tree);
      if (symbol == 256) return;
      if (symbol < 256) { Write(static_cast<uint8_t>(symbol)); continue; }
      if (symbol > 285) throw Bad();
      const auto [length, length_bits] = kLengths[symbol - 257];
      const auto size = length + Bits(length_bits);
      const auto back = Symbol(distance_tree);
      if (back > 29) throw Bad();
      const auto [least, distance_bits] = kDistances[back];
      const auto distance = least + Bits(distance_bits);
      if (distance > out_.size() - first_) throw Bad();
      for (unsigned i = 0; i < size; ++i) Write(out_[out_.size() - distance]);
    }
  }

  Bytes& in_;
  const size_t size_;
  Bytes out_;
  size_t at_ = 0, first_ = 0;
  unsigned byte_ = 0, bits_ = 0;
};

// Makes a page of random members and blocks. Its codes are of all lengths, also of those that no program would choose.
class Writer {
 public:
  explicit Writer(std::mt19937_64& random) : random_(random) {}
  struct Written { Bytes page, text; bool valid; };
  Written Page() {
    for (auto members = Chance(5) ? 2 + Below(3) : 1; members--;) Member();
    return {std::move(out_), std::move(text_), valid_};
  }

 private:
  size_t Below(size_t end) { return random_() % end; }
  bool Chance(size_t one_in) { return !Below(one_in); }
  void Put(unsigned value, unsigned width) {
    while (width) {
      if (bit_ == 0) out_.push_back(0);
      const auto count = std::min(width, 8 - bit_);
      out_.back() |= static_cast<uint8_t>((value & ((1U << count) - 1)) << bit_);
      value >>= count;
      width -= count;
      bit_ = (bit_ + count) % 8;
    }
  }
  void Bytes4(uint32_t value) { for (int i = 0; i < 4; ++i) out_.push_back(static_cast<uint8_t>(value >> 8 * i)); }

  void Member() {
    const auto begin = out_.size();
    const auto flags = Chance(3) ? Below(32) : 0;
    for (const size_t byte : {size_t{31}, size_t{139}, size_t{8}, flags, Below(256), Below(256), Below(256), Below(256), Below(256), Below(256)})
      out_.push_back(static_cast<uint8_t>(byte));
    if (flags & 4) {
      const auto size = Below(300);
      out_.push_back(static_cast<uint8_t>(size));
      out_.push_back(static_cast<uint8_t>(size >> 8));
      for (size_t i = 0; i < size; ++i) out_.push_back(static_cast<uint8_t>(random_()));
    }
    for (const size_t flag : {8, 16}) if (flags & flag) {
      for (auto size = Below(20); size--;) out_.push_back(static_cast<uint8_t>(1 + Below(255)));
      out_.push_back(0);
    }
    if (flags & 2) {
      const auto crc = Checksum(out_.data() + begin, out_.size() - begin);
      out_.push_back(static_cast<uint8_t>(crc));
      out_.push_back(static_cast<uint8_t>(crc >> 8));
    }
    first_ = text_.size();
    bit_ = 0;
    for (auto blocks = 1 + Below(4); blocks--;) {
      Put(!blocks, 1);
      const auto kind = Below(8);
      Put(kind == 0 ? 0 : kind < 3 ? 1 : 2, 2);
      if (!kind) Stored();
      else if (kind < 3) Fixed();
      else Dynamic();
    }
    bit_ = 0;
    Bytes4(Checksum(text_.data() + first_, text_.size() - first_));
    Bytes4(static_cast<uint32_t>(text_.size() - first_));
  }
  void Stored() {
    bit_ = 0;
    const auto size = Chance(100) ? 65535 : Below(Chance(2) ? 4 : 600);
    Bytes4(static_cast<uint32_t>(size | (size ^ 0xffff) << 16));
    for (size_t i = 0; i < size; ++i) text_.push_back(static_cast<uint8_t>(random_()));
    out_.insert(out_.end(), text_.end() - static_cast<ptrdiff_t>(size), text_.end());
  }
  void Fixed() {
    Bytes literals(288, 8), distances(32, 5);
    std::fill_n(literals.begin() + 144, 112, 9);
    std::fill_n(literals.begin() + 256, 24, 7);
    const auto literal_codes = CodesOf(literals), distance_codes = CodesOf(distances);
    Tokens(literals, literal_codes, distances, distance_codes);
  }

  // A code of `count` symbols that uses all bits, or one of a single symbol that does not. It splits one place after the other.
  Bytes Widths(size_t count, unsigned most) {
    if (count < 2) return Bytes(count, 1);
    Bytes widths{0};
    const auto deep = Chance(2);  // Most of the time at the last place, for a few very long codes.
    while (widths.size() < count) {
      auto at = deep && !Chance(4) ? widths.size() - 1 : Below(widths.size());
      while (widths[at] == most) at = (at + 1) % widths.size();
      widths.push_back(++widths[at]);
    }
    std::shuffle(widths.begin(), widths.end(), random_);
    return widths;
  }
  // The first bit of a code is its highest one, and the page has it first. So it is the lowest one here.
  static std::vector<unsigned> CodesOf(const Bytes& widths) {
    std::vector<unsigned> codes(widths.size());
    unsigned next = 0;
    for (unsigned width = 1; width <= 15; ++width, next *= 2)
      for (size_t i = 0; i < widths.size(); ++i) if (widths[i] == width) {
        for (unsigned bit = 0; bit < width; ++bit) codes[i] |= (next >> bit & 1) << (width - 1 - bit);
        ++next;
      }
    return codes;
  }
  // Gives `count` of the symbols from `begin` on a place.
  Bytes Choose(size_t all, size_t count, std::optional<size_t> one, unsigned most) {
    std::vector<size_t> symbols;
    for (size_t i = 0; i < all; ++i) if (i != one) symbols.push_back(i);
    std::shuffle(symbols.begin(), symbols.end(), random_);
    if (one) symbols.insert(symbols.begin(), *one);
    Bytes out(all);
    const auto widths = Widths(count, most);
    for (size_t i = 0; i < count; ++i) out[symbols[i]] = widths[i];
    return out;
  }
  void Dynamic() {
    auto literals = Choose(286, Chance(20) ? 1 : 2 + Below(Chance(2) ? 30 : 285), 256, 15);
    auto distances = Choose(30, Chance(4) ? Below(3) : 1 + Below(30), {}, 15);
    const auto literal_codes = CodesOf(literals), distance_codes = CodesOf(distances);
    const auto shorten = [&](Bytes& widths, size_t least) { while (widths.size() > least && !widths.back() && !Chance(10)) widths.pop_back(); };
    auto sent = literals, sent_distances = distances;
    shorten(sent, 257);
    shorten(sent_distances, 1);
    if (Chance(100)) {  // There are only 30, although the page has room for the number 32.
      sent_distances.resize(31 + Below(2));
      valid_ = false;
    }
    // One code more than there is room for. No copy uses it.
    if (const auto unused = std::ranges::find(sent_distances, 0); std::ranges::count(distances, 0) < 29 && unused != sent_distances.end() && Chance(50)) {
      *unused = 1;
      valid_ = false;
    }
    const auto literal_count = sent.size(), distance_count = sent_distances.size();
    sent.insert(sent.end(), sent_distances.begin(), sent_distances.end());
    // Each width by itself, or some that are alike at once.
    struct Item { unsigned symbol, more, bits; };
    std::vector<Item> items;
    for (size_t i = 0; i < sent.size();) {
      size_t alike = 1;
      while (i + alike < sent.size() && sent[i + alike] == sent[i]) ++alike;
      if (sent[i] == 0 && alike >= 11 && !Chance(5)) { const auto n = std::min<size_t>(alike, 138); items.push_back({18, static_cast<unsigned>(n - 11), 7}); i += n; }
      else if (sent[i] == 0 && alike >= 3 && !Chance(5)) { const auto n = std::min<size_t>(alike, 10); items.push_back({17, static_cast<unsigned>(n - 3), 3}); i += n; }
      else if (i && sent[i] == sent[i - 1] && alike >= 3 && !Chance(5)) { const auto n = 3 + Below(std::min<size_t>(alike, 6) - 2); items.push_back({16, static_cast<unsigned>(n - 3), 2}); i += n; }
      else items.push_back({sent[i++], 0, 0});
    }
    std::array<bool, 19> used{};
    for (const auto& item : items) used[item.symbol] = true;
    while (std::ranges::count(used, true) < 2) used[Below(19)] = true;
    const auto widths = Widths(static_cast<size_t>(std::ranges::count(used, true)), 7);
    Bytes alphabet(19);
    for (size_t i = 0, next = 0; i < 19; ++i) if (used[i]) alphabet[i] = widths[next++];
    const auto codes = CodesOf(alphabet);
    size_t width_count = 19;
    while (width_count > 4 && !alphabet[kOrder[width_count - 1]]) --width_count;
    Put(static_cast<unsigned>(literal_count - 257), 5);
    Put(static_cast<unsigned>(distance_count - 1), 5);
    Put(static_cast<unsigned>(width_count - 4), 4);
    for (size_t i = 0; i < width_count; ++i) Put(alphabet[kOrder[i]], 3);
    for (const auto& item : items) { Put(codes[item.symbol], alphabet[item.symbol]); Put(item.more, item.bits); }
    Tokens(literals, literal_codes, distances, distance_codes);
  }
  void Tokens(const Bytes& literals, const std::vector<unsigned>& literal_codes, const Bytes& distances, const std::vector<unsigned>& distance_codes) {
    std::vector<size_t> bytes, lengths, backs;
    for (size_t i = 0; i < 256; ++i) if (literals[i]) bytes.push_back(i);
    for (size_t i = 257; i < 286; ++i) if (literals[i]) lengths.push_back(i);
    for (size_t i = 0; i < 30; ++i) if (distances[i]) backs.push_back(i);
    const auto copies = Below(5);
    for (auto count = Below(Chance(30) ? 3000 : 100); count--;) {
      auto room = text_.size() - first_;
      // A copy out of the member before is not allowed, although all bytes and the checksum are right.
      if (first_ && Chance(1000)) room = text_.size();
      const auto possible = static_cast<size_t>(std::ranges::count_if(backs, [&](size_t symbol) { return kDistances[symbol].first <= room; }));
      if (!lengths.empty() && possible && (bytes.empty() || Below(5) < copies)) {
        const auto symbol = lengths[Below(lengths.size())], place = backs[Below(possible)];
        const auto [least, length_bits] = kLengths[symbol - 257];
        const auto [nearest, distance_bits] = kDistances[place];
        const auto more = Below(size_t{1} << length_bits), further = Below(std::min<size_t>(size_t{1} << distance_bits, room - nearest + 1));
        Put(literal_codes[symbol], literals[symbol]);
        Put(static_cast<unsigned>(more), length_bits);
        Put(distance_codes[place], distances[place]);
        Put(static_cast<unsigned>(further), distance_bits);
        valid_ = valid_ && nearest + further <= text_.size() - first_;
        for (size_t i = 0; i < least + more; ++i) text_.push_back(text_[text_.size() - nearest - further]);
      } else if (!bytes.empty()) {
        const auto byte = bytes[Below(bytes.size())];
        Put(literal_codes[byte], literals[byte]);
        text_.push_back(static_cast<uint8_t>(byte));
      }
    }
    Put(literal_codes[256], literals[256]);
  }

  std::mt19937_64& random_;
  Bytes out_, text_;
  size_t first_ = 0;
  bool valid_ = true;
  unsigned bit_ = 0;  // of the last byte, or 0 if the next one begins
};

// The page ends where its buffer does. So does the text, or it has a few bytes behind it that nobody may write.
// AddressSanitizer sees a single byte too far.
std::optional<Bytes> Decode(quixote::detail::parquet_gzip::Decoder& decoder, const Bytes& page, size_t size, size_t step, size_t guard) {
  std::unique_ptr<uint8_t[]> in(new uint8_t[page.size()]), out(new uint8_t[size + guard]);
  std::ranges::copy(page, in.get());
  std::memset(out.get(), 0xa5, size + guard);
  // A step can go over what it was given by two literals and the longest copy.
  constexpr size_t kOver = 2 + 258 - 1;
  size_t steps = 0;
  bool good = false;
  try {
    decoder.Begin(std::as_bytes(std::span(in.get(), page.size())), std::as_writable_bytes(std::span(out.get(), size)));
    // Every step takes from its quantum, so that a query can stop here.
    for (;;) {
      CHECK(++steps <= 2 * (page.size() + size) + 100);
      size_t quantum = step;
      if (decoder.Advance(quantum)) break;
      CHECK(!quantum);
    }
    good = true;
  } catch (const quixote::EngineError& error) {
    CHECK(error.code() == quixote::ErrorCode::Invalid);
  }
  if (good && step < size) CHECK(steps >= size / (step + kOver));
  CHECK(std::all_of(out.get() + size, out.get() + size + guard, [](uint8_t byte) { return byte == 0xa5; }));
  return good ? std::optional(Bytes(out.get(), out.get() + size)) : std::nullopt;
}
}  // namespace

int main(int count, char** arguments) {
  const uint64_t seed = count > 1 ? std::strtoull(arguments[1], nullptr, 10) : 1, cases = count > 2 ? std::strtoull(arguments[2], nullptr, 10) : 60'000;
  const uint64_t only = count > 3 ? std::strtoull(arguments[3], nullptr, 10) : 0;
  auto decoder = std::make_unique<quixote::detail::parquet_gzip::Decoder>();  // One for all, as a column has.
  uint64_t good = 0, repaired = 0, bad = 0;
  for (uint64_t i = only; i < (count > 3 ? only + 1 : cases); ++i) {
    // Each case has its own numbers, so that one that fails can be tried alone, with its number as a third argument.
    std::mt19937_64 random(seed * 1'000'003 + i);
    const auto below = [&](size_t end) { return static_cast<size_t>(random() % end); };
    auto [page, text, valid] = Writer(random).Page();
    auto size = text.size();
    const auto harm = below(8);
    if (harm == 1 || harm == 2) for (auto flips = 1 + below(3); flips--;) page[below(page.size())] ^= static_cast<uint8_t>(1U << below(8));
    if (harm == 3) page.resize(below(page.size()));
    if (harm == 4) for (auto bytes = 1 + below(8); bytes--;) page[below(page.size())] = static_cast<uint8_t>(random());
    if (harm == 5) size = size && below(2) ? size - 1 - below(std::min<size_t>(size, 300)) : size + 1 + below(300);
    if (harm == 6) page.insert(page.begin() + static_cast<ptrdiff_t>(below(page.size() + 1)), 1 + below(9), static_cast<uint8_t>(random()));
    // A flipped bit nearly always changes the text, and then the checksum says so. With that put right, the rest has to agree.
    if (harm && below(2))
      if (const auto changed = SlowDecoder::Run(page, 1 << 20, true)) {
        size = changed->size();
        ++repaired;
      }
    const auto expected = SlowDecoder::Run(page, size, false);
    if (!harm) CHECK(valid ? expected == text : !expected);
    ++(expected ? good : bad);
    constexpr size_t kSteps[] = {1, 7, 100, 1000, 40000, 131072, SIZE_MAX};
    const auto step = kSteps[below(std::size(kSteps))];
    if (Decode(*decoder, page, size, step, below(2) * 16) != expected) {
      std::printf("seed %llu, case %llu, damage %zu, steps of %zu: it should be %s\n", static_cast<unsigned long long>(seed),
                  static_cast<unsigned long long>(i), harm, step, expected ? "a good page" : "an error");
      return 1;
    }
  }
  std::printf("seed %llu: %llu good pages, %llu of them damaged ones with a new checksum, and %llu that are errors\n", static_cast<unsigned long long>(seed),
              static_cast<unsigned long long>(good), static_cast<unsigned long long>(repaired), static_cast<unsigned long long>(bad));
}
