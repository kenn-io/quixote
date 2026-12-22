// SPDX-License-Identifier: MIT
// The vector versions of the UTF-8 check against the scalar one, and the scalar
// one against the ranges that the standard gives.
#include "check.h"
#include "utf8_check.h"
#include <array>
#include <initializer_list>
#include <random>
#include <string>
#include <string_view>
#include <vector>

using namespace quixote::detail;

namespace {
bool Valid(std::string_view text) {
  const auto* data = reinterpret_cast<const uint8_t*>(text.data());
  const bool scalar = ValidUtf8Scalar(data, text.size());
  CHECK(ValidUtf8(data, text.size()) == scalar);
#if defined(QUIXOTE_HAS_UTF8_AVX2)
  if (__builtin_cpu_supports("avx2")) CHECK(ValidUtf8Avx2(data, text.size()) == scalar);
#endif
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

int main() {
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

  // Every lead byte with bytes from both sides of each boundary, whole and cut
  // short, across the ends of vectors and blocks, before nothing and before text.
  const auto edges = {0x00, 0x7f, 0x80, 0x8f, 0x90, 0x9f, 0xa0, 0xbf, 0xc0, 0xff};
  size_t valid = 0, invalid = 0;
  for (size_t start : {0, 13, 14, 15, 29, 30, 31, 61, 62, 63, 125, 126, 127}) {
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
  CHECK(valid > 10'000 && invalid > 1'000'000);

  // Damaged text at every position around the ends of vectors and blocks.
  using namespace std::string_view_literals;
  const auto wrong = {"\x80"sv, "\xbf"sv, "\xc0\x80"sv, "\xc1\xbf"sv, "\xc3"sv, "\xc3\x28"sv, "\xe0\x80\x80"sv, "\xe0\x9f\xbf"sv,
                      "\xe2\x82"sv, "\xe2"sv, "\xed\xa0\x80"sv, "\xed\xbf\xbf"sv, "\xf0\x80\x80\x80"sv, "\xf0\x8f\xbf\xbf"sv,
                      "\xf0\x9f\x98"sv, "\xf4\x90\x80\x80"sv, "\xf5\x80\x80\x80"sv, "\xff"sv, "\xfe"sv, "\xc3\xa9\xa9"sv,
                      "\xc3\0"sv, "\xe2\x82\0"sv, "\xe2\0\xac"sv};
  const auto right = {""sv, "\0"sv, "\xc2\x80"sv, "\xc3\xa9"sv, "\xe0\xa0\x80"sv, "\xed\x9f\xbf"sv, "\xee\x80\x80"sv,
                      "\xf0\x90\x80\x80"sv, "\xf4\x8f\xbf\xbf"sv};
  for (const std::string fill : {"a", "\xc3\xa9"}) {
    std::string before;
    for (int i = 0; i < 140; ++i) {
      for (const std::string after : {"", "b", "\xe2\x82\xac"}) {
        for (auto part : wrong) CHECK(!Valid(before + std::string(part) + after));
        for (auto part : right) CHECK(Valid(before + std::string(part) + after));
      }
      before += fill;
    }
  }

  // Random edits of random text.
  std::mt19937_64 random(11);
  for (int i = 0; i < 200'000; ++i) {
    std::string s;
    for (size_t want = random() % 200; s.size() < want;) s += random() % 3 ? "abc" : Encode(random() % 2 ? random() % 0xd800 : 0x10000 + random() % 0x100000);
    if (!s.empty()) s[random() % s.size()] = static_cast<char>(random());
    Valid(s);
  }
}
