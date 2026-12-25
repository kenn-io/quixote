// SPDX-License-Identifier: MIT
// The vector versions of the UTF-8 check against the scalar one, and the scalar
// one against the ranges that the standard gives.
#include "check.h"
#include "regex_engine.h"
#include "utf8_check.h"
#include <array>
#include <initializer_list>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace quixote::detail;

namespace {
// A sanitizer makes each case about ten times slower. It then gets fewer random
// cases and starting positions, but still every kind.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
constexpr bool sanitized = true;
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer) || __has_feature(memory_sanitizer)
constexpr bool sanitized = true;
#else
constexpr bool sanitized = false;
#endif
#else
constexpr bool sanitized = false;
#endif

bool Valid(std::string_view text) {
  const auto* data = reinterpret_cast<const uint8_t*>(text.data());
  const bool scalar = ValidUtf8Scalar(data, text.size());
  CHECK(ValidUtf8(data, text.size()) == scalar);
  // Bytes after the text may be read, but must not count, whatever they are.
  static std::string longer;  // One buffer for all of the million cases.
  longer.assign(text);
  for (const char after : {'\x80', '\xc3', 'a'}) {
    longer.resize(text.size());
    longer.append(64, after);
    CHECK(ValidUtf8(reinterpret_cast<const uint8_t*>(longer.data()), text.size(), longer.size()) == scalar);
  }
  // Without one ASCII character, and only from some byte on. Nothing before that byte may count.
  for (const char excluded : {'\n', 'b'}) {
    const bool without = scalar && text.find(excluded) == std::string_view::npos;
    CHECK(ValidUtf8Without(static_cast<uint8_t>(excluded), data, 0, text.size()) == without);
    const size_t begin = text.size() % 67;
    longer.assign(begin, excluded == 'b' ? 'b' : '\xe2');
    longer.append(text);
    CHECK(ValidUtf8Without(static_cast<uint8_t>(excluded), reinterpret_cast<const uint8_t*>(longer.data()), begin, longer.size()) == without);
  }
  return scalar;
}

std::string Encode(uint32_t c) {
  std::string s;
  if (c < 0x80) return {static_cast<char>(c)};
  const int more = c < 0x800 ? 1 : c < 0x10000 ? 2 : 3;
  const uint32_t lead[]{0, 0xc0, 0xe0, 0xf0};
  s += static_cast<char>(lead[more] | (c >> (6 * more)));
  for (int i = more; i-- > 0;) s += static_cast<char>(0x80 | ((c >> (6 * i)) & 63));
  return s;
}
}

// REGEXP_REPLACE that takes one field out of a text and drops the rest. Whether whole blocks of the rest are looked at,
// and from which character on, must not change the answer. Blocks cannot tell one character that is not ASCII from
// another, so they are of no use for a class that leaves some of them out.
void RestOfAText() {
  struct Case { std::string_view rest; std::vector<std::string_view> matching, others; };
  const std::string many = "ππππππππ", ascii(100, 'z'), long_text = many + ascii + many;
  const Case cases[] = {
    {"[^;]*", {many, long_text, "é", "\n", ""}, {";", "π;", "ππππππ;π"}},
    {".*", {many, long_text, "é", ";"}, {"\n", "π\n", "ππππππ\nπ"}},
    {"[^;é]*", {many, long_text, "\n", "雪"}, {"é", "πé", "ππππππé", "ππππππ;"}},
    {"[^\\n雪]*", {many, long_text, "é", ";"}, {"雪", "π雪", "ππππππ雪π", "ππππππ\n"}},
  };
  for (const auto& [rest, matching, others] : cases) {
    for (const int decoded_first : {0, 1, 4, 100}) {
      const auto program = CompileRegex("^id:([^;]+);" + std::string(rest) + "$", "\\1", decoded_first);
      const auto rewrite = BorrowedRewrite(*program);
      CHECK(rewrite);
      for (const bool matches : {true, false})
        for (const auto end : matches ? matching : others)
          for (const auto& before : {std::string(), ascii}) {
            const auto text = "id:field;" + before + std::string(end);
            CHECK(rewrite(*program, text) == (matches ? "field" : text));
          }
    }
  }
}

int main() {
  RestOfAText();
  // Every code point, 64 to a string, and every surrogate.
  std::string text;
  for (uint32_t c = 0; c < 0x110000; ++c) {
    if (c >= 0xd800 && c < 0xe000) {
      CHECK(!Valid(Encode(c)));
      continue;
    }
    text += Encode(c);
    if (c % 64 == 63) {
      CHECK(Valid(text));
      text.clear();
    }
  }
  for (uint32_t c : {0x110000U, 0x13ffffU, 0x1fffffU}) CHECK(!Valid(Encode(c)));

  // Every pair of bytes. The kernels look it up in tables. They take a shorter way if the
  // block has only characters of one and two bytes, so each pair also comes after a longer one.
  for (const std::string before : {"", "\xe2\x82\xac"})
    for (int pair = 0; pair < 0x10000; ++pair) Valid(before + static_cast<char>(pair >> 8) + static_cast<char>(pair));
  // Every lead byte with bytes from both sides of each boundary, whole and cut
  // short, across the ends of vectors and blocks, before nothing and before text.
  // Under a sanitizer only across the end of a short vector and of the first block.
  const auto edges = {0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xff};
  size_t valid = 0, invalid = 0;
  for (size_t start : {0, 13, 14, 15, 29, 30, 31, 61, 62, 63, 125, 126, 127}) {
    if (sanitized && start != 0 && start != 15 && (start < 61 || start > 63)) continue;
    for (int first = 0xc0; first < 0x100; ++first) {
      for (int second : edges) {
        for (int third : edges) {
          for (int fourth : {0x41, 0x80, 0xbf, 0xc0}) {
            std::string s(start, 'a');
            for (int c : {first, second, third, fourth}) {
              s += static_cast<char>(c);
              ++(Valid(s) ? valid : invalid);
            }
            s += 'b';
            ++(Valid(s) ? valid : invalid);
          }
        }
      }
    }
  }
  CHECK(sanitized ? valid > 1'000 && invalid > 200'000 : valid > 10'000 && invalid > 1'000'000);

  // Damaged text at every position around the ends of vectors and blocks, after
  // characters of one, two and three bytes, which the kernels treat differently.
  using namespace std::string_view_literals;
  const auto wrong = {"\x80"sv, "\xbf"sv, "\xc0\x80"sv, "\xc1\xbf"sv, "\xc3"sv, "\xc3\x28"sv, "\xe0\x80\x80"sv, "\xe0\x9f\xbf"sv,
                      "\xe2\x82"sv, "\xe2"sv, "\xed\xa0\x80"sv, "\xed\xbf\xbf"sv, "\xf0\x80\x80\x80"sv, "\xf0\x8f\xbf\xbf"sv,
                      "\xf0\x9f\x98"sv, "\xf4\x90\x80\x80"sv, "\xf5\x80\x80\x80"sv, "\xff"sv, "\xfe"sv, "\xc3\xa9\xa9"sv,
                      "\xc3\0"sv, "\xe2\x82\0"sv, "\xe2\0\xac"sv};
  const auto right = {""sv, "\0"sv, "\xc2\x80"sv, "\xc3\xa9"sv, "\xe0\xa0\x80"sv, "\xed\x9f\xbf"sv, "\xee\x80\x80"sv,
                      "\xf0\x90\x80\x80"sv, "\xf4\x8f\xbf\xbf"sv};
  // The last kind has one long character early in a block and none near its end.
  const std::pair<std::string, std::string> texts[] = {{"", "a"}, {"", "\xc3\xa9"}, {"", "\xe2\x82\xac"}, {"\xe2\x82\xac", "\xc3\xa9"}};
  for (const auto& [first, fill] : texts) {
    std::string before = first;
    for (int i = 0; i < (sanitized ? 70 : 140); ++i) {
      for (const std::string after : {"", "b", "\xe2\x82\xac"}) {
        for (auto part : wrong) CHECK(!Valid(before + std::string(part) + after));
        for (auto part : right) CHECK(Valid(before + std::string(part) + after));
      }
      before += fill;
    }
  }

  // A character divided between two strings, next to each other or with an empty one between
  // them. All bytes together are valid.
  for (const std::string whole : {"\xd0\xa9", "\xe2\x82\xac", "\xf0\x9f\x98\x80"}) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(whole.data());
    const auto size = static_cast<int32_t>(whole.size());
    for (int32_t cut = 1; cut < size; ++cut) {
      const int32_t ends[] = {0, cut, cut, size};
      CHECK(ValidUtf8(bytes, whole.size()) && !ValidStrings(bytes, ends, 3, whole.size()));
      CHECK(!ValidStrings(bytes, ends + 1, 2, whole.size()) && !ValidStrings(bytes, ends, 2, whole.size()));
    }
    const int32_t around[] = {0, 0, size, size};
    CHECK(ValidStrings(bytes, around, 3, whole.size()));
  }

  // Random edits of random text.
  std::mt19937_64 random(11);
  for (int i = 0; i < (sanitized ? 20'000 : 200'000); ++i) {
    std::string s;
    for (size_t want = random() % 200; s.size() < want;) s += random() % 3 ? "abc" : Encode(random() % 2 ? random() % 0xd800 : 0x10000 + random() % 0x100000);
    if (!s.empty()) s[random() % s.size()] = static_cast<char>(random());
    Valid(s);
  }

  // Text that changes between ASCII, two-byte and longer characters, and the
  // same strings with their lengths between them as in a PLAIN page. Lengths on
  // both sides of 128 and 256 have bytes that are ASCII, and others that are not.
  const std::string pieces[] = {"a", "bc/", "é", "ж", "€", "😀", std::string(40, 'x'), std::string(131, 'y'), "жизнь и ", "“”",
                                "\x80", "\xc3", "\xe2\x82", "\xf0\x9f\x98", "\xed\xa0\x80", "\xc0\xaf", "\xf5"};
  size_t good_pages = 0, bad_pages = 0;
  for (int page = 0; page < (sanitized ? 6'000 : 60'000); ++page) {
    std::vector<uint8_t> bytes(random() % 3);
    std::vector<uint32_t> offsets;
    std::vector<uint8_t> values;
    std::vector<int32_t> ends{0};
    std::vector<bool> valid_from;
    bool all_valid = true;
    const size_t count = 1 + random() % 6;
    for (size_t i = 0; i < count; ++i) {
      std::string value;
      for (auto n = random() % (random() % 4 ? 6 : 40); n; --n) value += pieces[random() % 128 ? random() % 10 : 10 + random() % 7];
      if (random() % 200 == 0) value = "\xa9" + value;
      if (random() % 200 == 0) value += "\xd0";
      valid_from.push_back(Valid(value));
      all_valid &= valid_from.back();
      values.insert(values.end(), value.begin(), value.end());
      ends.push_back(static_cast<int32_t>(values.size()));
      offsets.push_back(static_cast<uint32_t>(bytes.size()));
      const auto length = static_cast<uint32_t>(value.size());
      for (int shift = 0; shift < 32; shift += 8) bytes.push_back(static_cast<uint8_t>(length >> shift));
      bytes.insert(bytes.end(), value.begin(), value.end());
    }
    const auto end = bytes.size();
    bytes.insert(bytes.end(), random() % 100, 0x80);
    CHECK(ValidPlainStrings(bytes.data(), offsets.data(), count, end, bytes.size()) == all_valid);
    // Without lengths between them, from each string to the last. The buffer ends
    // with the last string, so a read past it is an error of its own.
    values.shrink_to_fit();
    bool rest = true;
    for (size_t first = count; first-- > 0;) {
      rest &= valid_from[first];
      CHECK(ValidStrings(values.data(), ends.data() + first, count - first, values.size()) == rest);
    }
    ++(all_valid ? good_pages : bad_pages);
  }
  CHECK(good_pages > (sanitized ? 1'000 : 10'000) && bad_pages > (sanitized ? 100 : 1'000));
  CHECK(ValidPlainStrings(nullptr, nullptr, 0, 0, 0));
}
