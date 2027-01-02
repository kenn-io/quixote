// SPDX-License-Identifier: MIT
#include "simd_filter.h"
#include "array_fixture.h"
#include "range_selection.h"
#include "check.h"
#include "kernels_ext.h"
#include "date_lanes.h"
#include "decimal_lanes.h"
#include "string_ops.h"
#include "group_hash.h"
#include "group_probe.h"
#if defined(QUIXOTE_TEST_SIMD_PARQUET)
#include "parquet/rle.h"
#if defined(QUIXOTE_TEST_DICTIONARY_AVX2)
#include "parquet/rle_avx2.h"
#endif
#endif
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <vector>
#include "run_test.h"
#include "test_platform.h"

using namespace quixote::detail;

class GuardPage {
 public:
  GuardPage() : size_(sysconf(_SC_PAGESIZE)) {
    auto* mapping = mmap(nullptr, 2 * size_, PROT_READ | PROT_WRITE, MAP_ANON | MAP_PRIVATE, -1, 0);
    CHECK(mapping != MAP_FAILED);
    end = static_cast<std::byte*>(mapping) + size_;
    CHECK(mprotect(end, size_, PROT_NONE) == 0);
  }
  ~GuardPage() { munmap(end - size_, 2 * size_); }
  std::byte* end;
 private:
  size_t size_;
};

void CheckUtf8Length() {
  GuardPage page;
  const auto count = NativeUtf8Counter();
  for (size_t length = 0; length <= 98; ++length) {
    auto* begin = reinterpret_cast<char*>(page.end) - length;
    std::string_view text(begin, length);
    std::memset(begin, 'a', length);
    CHECK(count(text) == length);
    // LENGTH counts non-continuation bytes even in malformed input.
    for (size_t i = 0; i < length; ++i) {
      begin[i] = static_cast<char>(i % 2 ? 0xbf : 0x80);
      CHECK(count(text) == length - i - 1);
      CHECK(CountUtf8StartsScalar(text) == length - i - 1);
    }
    for (size_t i = 0; i < length; ++i) {
      begin[i] = static_cast<char>(i % 2 ? 0xc0 : 0xff);
      CHECK(count(text) == i + 1);
      CHECK(CountUtf8StartsScalar(text) == i + 1);
    }
  }
}

void CheckLiteralSearch() {
  GuardPage page;
  const auto search = NativeLiteralSearch();
  // Failed candidates in earlier blocks must not hide the first full match.
  for (size_t length : {17U, 33U, 65U, 128U, 131U, 260U}) {
    auto* begin = reinterpret_cast<char*>(page.end) - length;
    const std::string_view text(begin, length);
    for (size_t pos = 0; pos + 3 <= length; ++pos) {
      std::memset(begin, 'a', length);
      std::memcpy(begin + pos, "aba", 3);
      CHECK(search(text, "aba") == pos);
      CHECK(search(text, "aca") == text.npos);
      CHECK(search(text, "aa") == text.find("aa"));
    }
  }
  // A PLAIN search can encounter zero bytes in lengths and in the literal.
  // Compare the dispatched search with scalar find right up to the page end.
  const std::string_view binary("x\0\xc3\xa9", 4);
  for (size_t prefix = 0; prefix <= 65; ++prefix) {
    auto* begin = reinterpret_cast<char*>(page.end) - prefix - binary.size();
    std::memset(begin, 'x', prefix);
    std::memcpy(begin + prefix, binary.data(), binary.size());
    const std::string_view text(begin, prefix + binary.size());
    CHECK(search(text, binary) == text.find(binary));
    CHECK(search(text, binary.substr(1)) == text.find(binary.substr(1)));
  }
  for (size_t length = 0; length <= 98; ++length) {
    auto* begin = reinterpret_cast<char*>(page.end) - length;
    std::string_view text(begin, length);
    for (size_t position = 0; position <= length; ++position) {
      std::memset(begin, 'a', length);
      if (position < length) begin[position] = 'b';
      for (std::string_view needle : {"", "b", "ba", "aba", "aaaaabaaaa", "aaaab"}) {
        CHECK(search(text, needle) == text.find(needle));
      }
    }
  }
}

void CheckLiteralSearchIgnoringCase() {
  GuardPage page;
  const auto search = NativeLiteralSearch(true);
  auto lower = [](std::string_view text) {
    std::string result(text);
    for (auto& c : result) if (c >= 'A' && c <= 'Z') c += 32;
    return result;
  };
  // Neighbours of the letters, and bytes that differ from a letter or a sign by the case bit alone.
  constexpr std::string_view bytes = "aAzZaAzZ@`[{\r-\xe1\xc1";
  static_assert(bytes.size() == 16);
  uint32_t state = 1;
  for (size_t length = 0; length <= 140; ++length) {
    auto* begin = reinterpret_cast<char*>(page.end) - length;
    const std::string_view text(begin, length);
    for (int round = 0; round < 8; ++round) {
      for (size_t i = 0; i < length; ++i) begin[i] = bytes[(state = state * 1664525 + 1013904223) >> 16 & 15];
      const auto folded = lower(text);
      for (std::string_view needle : {"", "a", "z", "@", "`", "[", "{", "-", "az", "a-", "@a", "`a", "za@", "a[z{"})
        CHECK(search(text, needle) == folded.find(needle));
      if (length >= 5) {
        const auto at = state % (length - 4);
        CHECK(search(text, lower(text.substr(at, 5))) == folded.find(folded.substr(at, 5)));
      }
    }
  }
}

template <class T> void CheckFilters() {
  GuardPage data, bits, indices;
  constexpr T low = std::numeric_limits<T>::min(), high = std::numeric_limits<T>::max();
  constexpr std::array<T, 8> values{0, low, high, -1, 9, 1, 7, -13};
  // Each eight rows begin at another value, so that no two groups of a mask are the same.
  const auto place = [](unsigned i) { return (i + i / 8) % 8; };
  for (unsigned n = 0; n <= 257; ++n) {
    for (unsigned skew : {0U, unsigned(sizeof(T)-1)}) {
      auto* output = indices.end - n * 4 - (skew ? 3 : 0);
      auto index_at = [&](unsigned i) {
        uint32_t value;
        std::memcpy(&value, output + i * 4, 4);
        return value;
      };
      auto* input = data.end - n * sizeof(T) - skew;
      for (unsigned i = 0; i < n; ++i)
        std::memcpy(input + i * sizeof(T), &values[place(i)], sizeof(T));
      for (unsigned offset = 0; offset < 16; ++offset) {
        auto bytes = (offset + n + 7) / 8;
        auto* valid = reinterpret_cast<uint8_t*>(bits.end) - bytes;
        for (auto pattern : {0xff, 0x00, 0x96, -1}) {
          std::memset(valid, pattern, bytes);
          if constexpr (sizeof(T) == 8) {
            for (bool less : {false, true}) {
              auto actual = SelectInt64(input, n, 0, less, output, pattern < 0 ? nullptr : valid, offset);
              unsigned expected = 0;
              for (unsigned i = 0; i < n; ++i) {
                const auto v = values[place(i)];
                if ((less ? v < 0 : v == 0) && (pattern < 0 || ((pattern >> ((offset+i)%8)) & 1))) {
                  CHECK(expected < actual && index_at(expected) == i);
                  ++expected;
                }
              }
              CHECK(actual == expected);
            }
          }
          for (auto [lo, hi] : {std::pair<T,T>{low,high}, {low,low}, {high,high}, {-1,7}, {1,0}}) {
            RangeColumn column{input, pattern < 0 ? nullptr : valid, offset, sizeof(T), lo, hi};
            auto actual = SelectRanges({&column,1}, n, output);
            unsigned expected = 0;
            for (unsigned i = 0; i < n; ++i) {
              auto v = values[place(i)];
              if (lo <= v && v <= hi && (pattern < 0 || ((pattern >> ((offset+i)%8)) & 1))) {
                CHECK(expected < actual && index_at(expected) == i);
                ++expected;
              }
            }
            CHECK(actual == expected);
          }
        }
      }
    }
  }
}
void CheckCompoundMask() {
  using namespace quixote;
  const Schema schema{{{"x", Type::Int64}, {"y", Type::Int64}}};
  std::vector<Cell> x(70, 2), y(70, 1);
  x[1] = {}; y[2] = {}; x[3] = 3; x[64] = 1;
  x[65] = -1; x[67] = {}; y[68] = {};
  const auto input = FixtureBatch(schema, {x, y}, 5, true);
  const auto expr = Col("x").LessEqual(Col("y")).Or(Col("x").IsIn({int64_t{-1}, int64_t{3}}))
      .Not().Or(Col("y").IsNull());
  const auto plan = BindFilter(BindInput(schema), expr);
  PredicateMask predicate;
  CHECK(predicate.Bind(*plan.predicates[0], Columns(input), 1, 69));
  CHECK(predicate.Mask(0, 0) == 0);
  CHECK(predicate.Mask(0, 64) == UINT64_C(0x7ffffffffffffffa));
  CHECK(predicate.Mask(64, 5) == 0b11010);
}

// Asking for some of the rows gives the same answer for them, and none for the others.
void CheckMaskOfOpenRows() {
  using namespace quixote;
  const std::array<std::string, 6> texts{"", "a", "ab", "abcd", "a text with this end", "a text with that end"};
  std::vector<Cell> x;
  auto bytes = std::make_shared<std::vector<std::byte>>();
  auto offsets = std::make_shared<std::vector<int32_t>>(1);
  for (int64_t i = 0; i < 70; ++i) {
    x.push_back(i % 7 ? Cell{i % 5} : Cell{});
    const auto text = std::as_bytes(std::span(texts[i % 6]));
    bytes->insert(bytes->end(), text.begin(), text.end());
    offsets->push_back(static_cast<int32_t>(bytes->size()));
  }
  auto valid = std::make_shared<std::array<std::byte, 9>>();
  valid->fill(std::byte{0b10111011});
  const auto ledger = std::make_shared<MemoryLedger>();
  auto columns = std::vector<Column>(1, Columns(FixtureBatch({{{"x", Type::Int64}}}, {x}, 5, true))[0]);
  columns.emplace_back(Buffer::Import(ledger, bytes, *bytes), Buffer::Import(ledger, valid, *valid), 0, 0,
                       Buffer::Import(ledger, offsets, std::as_bytes(std::span(*offsets))));
  const Schema schema{{{"x", Type::Int64}, {"s", Type::Utf8}}};
  const auto x_ = Col("x"), s_ = Col("s");
  const auto is = [&](size_t i) { return s_.Equal(LitUtf8(texts[i])); };
  for (const auto& expr : {is(0).Or(is(1)), is(4).Or(is(3)), is(5).Or(is(2)).Not(), x_.Less(Lit(int64_t{3})).And(is(4).Not()).Or(s_.IsNull().And(x_.Equal(Lit(int64_t{4})))),
                           x_.IsNull().Or(is(1)).Not(), s_.IsIn({texts[0], texts[2], texts[5]}).Or(x_.IsIn({int64_t{1}, int64_t{2}}))}) {
    const auto plan = BindFilter(BindInput(schema), expr);
    PredicateMask predicate;
    CHECK(plan.predicates.size() == 1 && predicate.Bind(*plan.predicates[0], columns, 1, 69));
    for (const unsigned count : {1u, 17u, 63u, 64u}) {
      const auto all = predicate.Mask(3, count);
      CHECK(all <= UINT64_MAX >> (64 - count));
      for (const uint64_t open : {UINT64_C(0), UINT64_C(1), UINT64_C(0x8000000000000000), UINT64_C(0x0101010101010101), UINT64_C(0xfffffffffffffffe), UINT64_C(0x5a5a5a5a5a5a5a5a)})
        CHECK(predicate.Mask(3, count, open) == (all & open));
    }
  }
}

// A text is looked up once among the entries of a dictionary, and the rows are compared by their numbers. Nobody has checked the dictionary of a file
// before. So this must leave it alone where it would read what is not there, or where the few rows are compared sooner than all entries.
void CheckTextsByNumber() {
  using namespace quixote;
  const auto ledger = std::make_shared<MemoryLedger>();
  const auto budget = std::make_shared<QueryBudget>(ledger, uint64_t{1} << 24);
  const auto import = [&]<class T>(const std::vector<T>& values) {
    const auto kept = std::make_shared<std::vector<T>>(values);
    return Buffer::Import(ledger, kept, std::as_bytes(std::span(*kept)));
  };
  const std::string all = "airmailair";
  struct Case { const char* what; std::vector<int32_t> offsets; std::vector<uint32_t> numbers; std::string text; uint64_t want; bool looks; };
  std::vector<Case> cases{{"a text", {0, 3, 7, 7}, {0, 1, 2, 1, 0}, "mail", 0b01010, true}, {"the empty text", {0, 3, 7, 7}, {0, 1, 2, 1, 0}, "", 0b00100, true},
                          {"a text that is not there", {0, 3, 7, 7}, {0, 1, 2, 1, 0}, "rail", 0, true}, {"two entries with one text", {0, 3, 7, 10}, {0, 1, 2}, "air", 0b101, true},
                          {"an unused entry behind the texts", {0, 3, 7, 1000}, {0, 1, 1}, "mail", 0b110, false}, {"an unused entry that ends before it begins", {0, 3, -5, 7}, {0, 0}, "air", 0b11, false},
                          {"many entries for few rows", std::vector<int32_t>(1001, 3), {0, 1, 2}, "air", 0b001, false}};
  cases.back().offsets[0] = 0;
  for (const auto& [what, offsets, numbers, text, want, looks] : cases) {
    Column column(import(numbers), {}, 0);
    column.children = NestedColumns::MakeDictionary(budget, Type::Utf8, offsets.size() - 1, Column(import(std::vector<char>(all.begin(), all.end())), {}, 0, 0, import(offsets), 4));
    const auto plan = BindFilter(BindInput({{{"s", Type::Utf8}}}), Col("s").Equal(LitUtf8(text)));
    PredicateMask predicate;
    const auto before = TextsLookedUp().load();
    const std::vector<Column> columns{column};
    if (!predicate.Bind(*plan.predicates[0], columns, 0, numbers.size()) || predicate.Mask(0, static_cast<unsigned>(numbers.size())) != want || (TextsLookedUp().load() != before) != looks)
      throw std::runtime_error(what);
  }
  // Every row is NULL. Then a dictionary can come without entries, and without the offset where the first would begin.
  Column nothing(import(std::vector<uint32_t>{7, 7, 7}), import(std::vector<std::byte>{std::byte{0}}), 0);
  nothing.children = NestedColumns::MakeDictionary(budget, Type::Utf8, 0, Column({}, {}, 0, 0, {}, 4));
  const std::vector<Column> columns{nothing};
  for (const auto& expr : {Col("s").Equal(LitUtf8("")), Col("s").Equal(LitUtf8("air")).Not()}) {
    const auto plan = BindFilter(BindInput({{{"s", Type::Utf8}}}), expr);
    PredicateMask predicate;
    CHECK(predicate.Bind(*plan.predicates[0], columns, 0, 3) && predicate.Mask(0, 3) == 0);
  }
}

// Ranges of texts go by the first eight bytes, and look further only where these are equal. What could go wrong there are texts that are
// shorter, have a zero byte or one above 127, or begin alike for eight bytes and more. So this compares each with each.
void CheckTextRanges() {
  using namespace quixote;
  const std::string zero(1, '\0'), url = "https://www.example.com/";
  const std::vector<std::string> texts{
      "", zero, zero + zero, "a", "a" + zero, "a" + zero + "b", "ab", "abc", "b", "B", "\x7f", "\x80", "\xff", std::string(8, '\xff'), std::string(9, '\xff'), std::string(8, '\x80'),
      "1234567", "1234567" + zero, "1234567" + zero + "9", "12345678", "12345678" + zero, "123456789", "12345679", "2012-06-01", "2012-06-02", url, url + "a", url + "a" + zero, url + "b", "\xc3\xa9t\xc3\xa9", "zzzzzzzz"};
  const size_t n = texts.size(), rows = 3 * n + 7;
  const size_t offset = 3, begin_row = 2, skipped = offset + begin_row;  // The column is a slice, and the batch begins later still.
  const auto at = [&](size_t row) -> const std::string& { return texts[row * 7 % n]; };
  const auto ledger = std::make_shared<MemoryLedger>();
  auto valid = std::make_shared<std::vector<std::byte>>(rows / 8 + 1);
  for (size_t i = 0; i < valid->size(); ++i) (*valid)[i] = std::byte(0b11101101 ^ (i % 3));
  auto narrow = std::make_shared<std::vector<int32_t>>(1);
  auto wide = std::make_shared<std::vector<int64_t>>(1);
  auto numbers = std::make_shared<std::vector<uint32_t>>();
  std::string all;
  for (size_t row = 0; row < rows; ++row) {
    all += at(row);
    narrow->push_back(static_cast<int32_t>(all.size()));
    wide->push_back(static_cast<int64_t>(all.size()));
    numbers->push_back(static_cast<uint32_t>(rows - 1 - row));  // For a column with a dictionary: the same texts in the other direction.
  }
  const auto budget = std::make_shared<QueryBudget>(ledger, uint64_t{1} << 28);
  GuardPage page;  // To read behind the last text is a fault.
  auto* const begin = page.end - all.size();
  std::memcpy(begin, all.data(), all.size());
  const auto bytes = [&] { return Buffer::Import(ledger, std::make_shared<int>(), {begin, all.size()}); };
  const auto numbers_of = [&](const auto& list) { return Buffer::Import(ledger, list, std::as_bytes(std::span(*list))); };
  const Schema schema{{{"s", Type::Utf8, true, {}}}};
  const auto s = Col("s");
  enum class Form { Narrow, Wide, Coded };
  for (const bool nulls : {false, true}) for (const auto form : {Form::Narrow, Form::Wide, Form::Coded}) {
    const auto validity = nulls ? Buffer::Import(ledger, valid, *valid) : Buffer();
    Column column{bytes(), validity, offset, 0, form == Form::Wide ? numbers_of(wide) : numbers_of(narrow), uint8_t(form == Form::Wide ? 8 : 4)};
    if (form == Form::Coded) {
      column.validity = {};
      column.offset = 0;
      auto entries = NestedColumns::MakeDictionary(budget, Type::Utf8, rows, column);
      column = Column(numbers_of(numbers), validity, offset);
      column.children = std::move(entries);
    }
    const std::vector<Column> columns{column};
    const auto check = [&](const Expr& expr, const auto& holds) {
      const auto plan = BindFilter(BindInput(schema), expr);
      PredicateMask predicate;
      CHECK(plan.predicates.size() == 1 && predicate.Bind(*plan.predicates[0], columns, begin_row, rows - skipped));
      for (size_t first = 0; first < rows - skipped; first += 61) {
        const auto count = static_cast<unsigned>(std::min<size_t>(61, rows - skipped - first));
        uint64_t want = 0;
        for (unsigned i = 0; i < count; ++i) {
          const auto row = skipped + first + i;
          const bool known = !nulls || std::to_integer<bool>((*valid)[row / 8] >> (row % 8) & std::byte{1});
          want |= uint64_t{known && holds(at(form == Form::Coded ? rows - 1 - row : row))} << i;
        }
        for (const uint64_t open : {UINT64_MAX, UINT64_C(0x0101010101010101), UINT64_C(0)}) CHECK(predicate.Mask(first, count, open) == (want & open));
      }
    };
    for (const auto& a : texts) {
      const auto literal = LitUtf8(a);
      check(s.Less(literal), [&](const auto& x) { return x < a; });
      check(s.LessEqual(literal), [&](const auto& x) { return x <= a; });
      check(s.Greater(literal), [&](const auto& x) { return x > a; });
      check(s.GreaterEqual(literal), [&](const auto& x) { return x >= a; });
      check(s.Less(literal).Not(), [&](const auto& x) { return !(x < a); });
      for (const auto& b : {texts[5], texts[19], texts[26]}) {
        check(ExprAccess::Between(s, literal, LitUtf8(b)), [&](const auto& x) { return a <= x && x <= b; });
        check(ExprAccess::Between(s, literal, LitUtf8(b), true).Not(), [&](const auto& x) { return !(std::min(a, b) <= x && x <= std::max(a, b)); });
      }
    }
  }
}

void CheckCompaction() {
  GuardPage page;
  for (unsigned n = 0; n <= 129; ++n) {
    auto* output = page.end - n * sizeof(uint32_t);
    // Every byte pattern in every lane. The first word can leave a gap
    // between the input position and the next output position.
    for (unsigned pattern = 0; pattern < 256; ++pattern) {
      const uint64_t word = pattern * UINT64_C(0x0101010101010101);
      auto count = CompactMasks(n, output, [&](size_t row, unsigned lanes) {
        return (row ? ~word : word) & (UINT64_MAX >> (64 - lanes));
      });
      size_t expected = 0;
      for (unsigned i = 0; i < n; ++i) {
        if (((pattern >> (i % 8)) & 1) == (i >= 64)) continue;
        CHECK(expected < count);
        uint32_t value;
        std::memcpy(&value, output + expected * 4, 4);
        CHECK(value == i);
        ++expected;
      }
      CHECK(count == expected);
    }
  }
}

template<class T> void CheckPairMasks() {
  GuardPage a, b;
  for (unsigned n = 0; n <= 64; ++n) {
    auto* lhs = a.end - sizeof(T) * n;
    auto* rhs = b.end - sizeof(T) * n;
    uint64_t equal = 0, less = 0, members = 0;
    for (unsigned i = 0; i < n; ++i) {
      T x = i % 5 == 0 ? std::numeric_limits<T>::min() : i % 3;
      T y = i % 7 == 0 ? std::numeric_limits<T>::max() : 1;
      std::memcpy(lhs + sizeof(T)*i, &x, sizeof(T));
      std::memcpy(rhs + sizeof(T)*i, &y, sizeof(T));
      equal |= uint64_t(x == y) << i;
      less |= uint64_t(x < y) << i;
    }
    CHECK(PairMask(lhs, rhs, sizeof(T), n, false) == equal);
    CHECK(PairMask(lhs, rhs, sizeof(T), n, true) == less);
    if constexpr (sizeof(T) == 4) {
      for (unsigned i = 0; i < n; ++i) {
        int32_t id = i % 33 - 1;
        std::memcpy(lhs + 4*i, &id, 4);
        members |= uint64_t(id == 31 || id == 0) << i;
      }
      const uint32_t small = 0x80000001u;
      CHECK(DictionaryMask(lhs, n, {&small, 1}) == members);
      const uint32_t words[]{0x80000000u, 1, 0, 0x10};
      members = 0;
      for (unsigned i = 0; i < n; ++i) {
        constexpr uint32_t ids[]{UINT32_MAX, 0, 31, 32, 64, 100, 99};
        const auto id = ids[i % 7];
        std::memcpy(lhs + 4*i, &id, 4);
        members |= uint64_t(id == 31 || id == 32 || id == 100) << i;
      }
      CHECK(DictionaryMask(lhs, n, words) == members);
#if defined(QUIXOTE_TEST_SIMD_PARQUET)
      auto* ids = reinterpret_cast<uint32_t*>(lhs);
      for (unsigned i = 0; i < n; ++i) ids[i] = i % 13;
      CHECK(parquet_scan::DictionaryIdsValid({ids, n}, 13));
      for (unsigned i = 0; i < n; ++i) {
        ids[i] = i % 2 ? UINT32_MAX : 13;
        CHECK(!parquet_scan::DictionaryIdsValid({ids, n}, 13));
        ids[i] = i % 13;
      }
#endif
    }
  }
}

void CheckProducts() {
  GuardPage a, b, output;
  auto* products = reinterpret_cast<int64_t*>(output.end) - 4;
  for (unsigned aw : {4U, 8U}) for (unsigned bw : {4U, 8U}) {
    const std::array<int64_t,4> left{INT32_MIN, INT32_MAX, -13, 27};
    const std::array<int64_t,4> right{INT32_MAX, INT32_MIN, -21, -17};
    for (unsigned skew : {0U, 1U}) {
      auto* lhs = a.end - 4 * aw - skew;
      auto* rhs = b.end - 4 * bw - skew;
      for (int i = 0; i < 4; ++i) {
        std::memcpy(lhs + i*aw, &left[i], aw);
        std::memcpy(rhs + i*bw, &right[i], bw);
      }
      CHECK(NarrowProducts(lhs,aw,rhs,bw,false,0,products));
      for (int i = 0; i < 4; ++i) CHECK(products[i] == left[i]*right[i]);
      CHECK(NarrowProducts(lhs,aw,rhs,bw,true,-1,products));
      for (int i = 0; i < 4; ++i) CHECK(products[i] == left[i]*(-1-right[i]));
      CHECK(!NarrowProducts(lhs,aw,rhs,bw,true,1,products));
      if (aw == 8) {
        const int64_t wide = INT64_MAX;
        std::memcpy(lhs, &wide, 8);
        CHECK(!NarrowProducts(lhs,aw,rhs,bw,false,0,products));
      }
    }
  }
}

// Every day of the range, with the vectors of this processor and with single numbers.
void CheckDateParts() {
  struct Single { using U = uint32_t; };
  const auto compare = [](DatePart part, const Days& days, uint64_t count, const auto& expected) {
    Days chosen, single;
    DateParts(part, days, count, chosen);
    DateSteps<Single>::Parts(part, days, count, single);
    for (uint64_t i = 0; i < count; ++i) CHECK(chosen[i] == expected(days[i]) && single[i] == chosen[i]);
  };
  const auto date = [](uint32_t day) { return GregorianDate(day + kLaneDay); };
  const auto number = [](int64_t year, int64_t month) { return static_cast<uint32_t>(DaysFromCivil(year, static_cast<int>(month), 1) - kLaneDay); };
  const auto day_of_year = [&](uint32_t day) { return day - number(date(day).year, 1) + 1; };
  for (uint32_t first = 0; first < kLaneDays; first += kLaneBlock) {
    Days days;
    const auto count = std::min<uint64_t>(kLaneBlock, kLaneDays - first);
    for (uint32_t i = 0; i < count; ++i) days[i] = first + i;
    compare(DatePart::Year, days, count, [&](uint32_t day) { return date(day).year; });
    compare(DatePart::Quarter, days, count, [&](uint32_t day) { return (date(day).month + 2) / 3; });
    compare(DatePart::Month, days, count, [&](uint32_t day) { return date(day).month; });
    // The first day was a Monday.
    compare(DatePart::Week, days, count, [&](uint32_t day) { return (day_of_year(day - day % 7 + 3) + 6) / 7; });
    compare(DatePart::Day, days, count, [&](uint32_t day) { return date(day).day; });
    compare(DatePart::DayOfYear, days, count, day_of_year);
    compare(DatePart::DayOfWeek, days, count, [&](uint32_t day) { return (day + 1) % 7; });
    compare(DatePart::IsoDayOfWeek, days, count, [&](uint32_t day) { return day % 7 + 1; });
    compare(DatePart::MonthNumber, days, count, [&](uint32_t day) { return (date(day).year - kLaneYear) * 12 + date(day).month - 1; });
    compare(DatePart::YearStart, days, count, [&](uint32_t day) { return number(date(day).year, 1); });
    compare(DatePart::QuarterStart, days, count, [&](uint32_t day) { return number(date(day).year, (date(day).month - 1) / 3 * 3 + 1); });
    compare(DatePart::MonthStart, days, count, [&](uint32_t day) { return number(date(day).year, date(day).month); });
    compare(DatePart::MonthEnd, days, count, [&](uint32_t day) {
      return number(date(day).year, date(day).month) + static_cast<uint32_t>(DaysInMonth(date(day).year, static_cast<int>(date(day).month))) - 1;
    });
  }
  for (uint32_t month = 0; month < kLaneMonths; ++month) {
    Days months, numbers, chosen, single;
    months.fill(month);
    for (uint32_t i = 0; i < 31; ++i) numbers[i] = i + 1;
    DaysInMonths(months, numbers, 31, chosen);
    DateSteps<Single>::InMonths(months, numbers, 31, single);
    const auto year = kLaneYear + month / 12, of_year = month % 12 + 1;
    for (uint32_t i = 0; i < 31; ++i) {
      const auto day = std::min<uint32_t>(i + 1, static_cast<uint32_t>(DaysInMonth(int64_t{year}, static_cast<int>(of_year))));
      CHECK(chosen[i] == number(year, of_year) + day - 1 && single[i] == chosen[i]);
    }
  }
}

void CheckGroupHashes() {
  GuardPage data, output;
  for (unsigned n = 0; n <= 257; ++n) {
    auto* keys = reinterpret_cast<int64_t*>(data.end) - n;
    auto* hashes = reinterpret_cast<uint32_t*>(output.end) - n;
    for (unsigned i = 0; i < n; ++i)
      keys[i] = std::bit_cast<int64_t>(0x92348765fedcba09ULL * i);
    HashGroupKeys(keys, n, hashes);
    for (unsigned i = 0; i < n; ++i) CHECK(hashes[i] == HashNumericGroupKey(keys[i], true));
    std::array<uint32_t, 32> slots{};
    for (size_t i = 0; i < slots.size(); ++i) slots[i] = i == 3 ? 0 : 40000 - i;
    // The probe overwrites hashes in place, including a tail at the guard page.
    ProbeGroupSlots(slots.data(), slots.size() - 1, hashes, n);
    for (unsigned i = 0; i < n; ++i)
      CHECK(hashes[i] == slots[HashNumericGroupKey(keys[i], true) & 31]);
  }
}

// Multiples of a number, and keys that differ only in some of their bits, wherever these are. Tables find the place of a
// key by the first or by the last bits of its hash, so the keys must spread in both.
void CheckGroupHashSpread() {
  constexpr size_t kKeys = 4096, kPlaces = 1024;
  std::vector<int64_t> keys;
  std::vector<uint32_t> hashes(kKeys);
  const auto check = [&] {
    HashGroupKeys(keys.data(), keys.size(), hashes.data());
    std::array<unsigned, kPlaces> first{}, last{};
    for (size_t i = 0; i < keys.size(); ++i) {
      CHECK(hashes[i] == HashNumericGroupKey(keys[i], true));
      ++first[hashes[i] / (UINT32_MAX / kPlaces + 1)];
      ++last[hashes[i] % kPlaces];
    }
    // At most four keys for each place on average.
    CHECK(*std::ranges::max_element(first) <= 24 && *std::ranges::max_element(last) <= 24);
  };
  keys.resize(kKeys);
  for (int64_t step = 1; step <= 5000; ++step) {
    for (size_t i = 0; i < kKeys; ++i) keys[i] = static_cast<int64_t>(i) * step;
    check();
  }
  for (int shift = 0; shift < 64; ++shift) {
    for (const uint64_t step : {1, 3, 10, 1000}) {
      if (step > 1 && shift > 40) continue;  // The largest key has 64 bits.
      for (const uint64_t start : {uint64_t{0}, uint64_t{1}, uint64_t{INT64_MAX}, 0 - uint64_t{1000}}) {
        keys.resize(shift < 52 ? kKeys : size_t{1} << (64 - shift));
        for (size_t i = 0; i < keys.size(); ++i) keys[i] = std::bit_cast<int64_t>(start + (i * step << shift));
        check();
      }
    }
  }
  // Whole numbers as DOUBLE differ mostly in their first bits too.
  keys.resize(kKeys);
  for (size_t i = 0; i < keys.size(); ++i) keys[i] = std::bit_cast<int64_t>(static_cast<double>(i));
  check();
}

#if defined(QUIXOTE_TEST_SIMD_PARQUET)
void CheckPackedIndices() {
  GuardPage input, output;
  for (unsigned n = 0; n <= 257; ++n) {
    auto* values = reinterpret_cast<uint32_t*>(output.end) - n;
    for (unsigned width : {4U, 6U, 8U, 12U, 16U}) {
      const auto groups = (n + 7) / 8;
      const auto bytes = groups * width + 1;
      auto* encoded = reinterpret_cast<uint8_t*>(input.end) - bytes;
      encoded[0] = groups * 2 + 1;
      std::memset(encoded + 1, 0, groups * width);
      for (unsigned i = 0; i < groups * 8; ++i) {
        for (unsigned b = 0; b < width; ++b) {
          const auto bit = i * width + b;
          encoded[1 + bit / 8] |= ((i * 739 >> b) & 1) << (bit % 8);
        }
      }
      parquet_scan::RleDecoder decoder;
      decoder.Reset({encoded, bytes}, width);
      decoder.Read({values, n});
      const auto mask = (1U << width) - 1;
      for (unsigned i = 0; i < n; ++i) CHECK(values[i] == ((i * 739) & mask));
    }
  }
}
#endif

#if defined(QUIXOTE_TEST_DICTIONARY_AVX2)
void CheckDictionaryGathers() {
  if (!__builtin_cpu_supports("avx2")) return;
  GuardPage dictionary, indices, output;
  for (unsigned width : {4U, 8U}) {
    for (unsigned skew : {0U, 1U}) {
      auto* dict = dictionary.end - 19 * width - skew;
      for (uint64_t j = 0; j < 19; ++j) {
        const auto value = j * 0xff00000011ULL;
        std::memcpy(dict + j * width, &value, width);
      }
      for (unsigned n = 0; n <= 257; ++n) {
        auto* ids = reinterpret_cast<uint32_t*>(indices.end) - n;
        auto* result = output.end - n * width - skew;
        for (unsigned i = 0; i < n; ++i) ids[i] = (i * 7 + 18) % 19;
        parquet_scan::GatherAvx2(dict, ids, result, n, width);
        for (unsigned i = 0; i < n; ++i)
          CHECK(std::memcmp(result + i * width, dict + ids[i] * width, width) == 0);
      }
    }
  }
}
#endif

// Compare the dispatched kernel to a scalar 128-bit oracle. A failure anywhere
// in a block must reject the narrow result, including at an odd final row.
void CheckDecimalProducts() {
  using quixote::Type;
  constexpr size_t rows = 67;
  std::array<int64_t, rows> prices;
  std::array<int32_t, rows> factors;
  const auto operand = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Decimal128(19, 0), false});
  BoundExpr expr{Op::Multiply, Type::Decimal128(38, 0), false};
  expr.left = expr.right = operand;
  KernelScratch::Slot slot(std::pmr::get_default_resource());
  for (const int precision : {18, 38}) {
    expr.type = Type::Decimal128(precision, 0);
    const int64_t hi = precision == 18 ? 999999999999999999LL : INT64_MAX;
    const int64_t lo = precision == 18 ? -hi : INT64_MIN;
    for (const auto factor : {INT32_MIN, -7, -2, -1, 0, 1, 2, 7, INT32_MAX}) {
      for (auto edge : std::array<int64_t, 10>{lo, hi, INT64_MIN, INT64_MAX,
               lo / 2, lo / 2 - 1, hi / 2, hi / 2 + 1, -4294967297LL, 4294967295LL}) {
        for (const size_t pos : {0U, 37U, 66U}) {
          for (size_t i = 0; i < rows; ++i) {
            prices[i] = (i % 2 ? -1 : 1) * (2147483649LL + int64_t(i));
            factors[i] = i % 2 ? -3 : 5;
          }
          prices[pos] = edge;
          factors[pos] = factor;
          Vector left{Vector::Decimal64, reinterpret_cast<const std::byte*>(prices.data())};
          for (bool literal : {false, true}) {
            Vector right{Vector::Decimal32, reinterpret_cast<const std::byte*>(factors.data())};
            if (literal) right = {.kind = Vector::DecimalScalar, .decimal = factor};
            std::array<Int128, rows> expected;
            for (size_t i = 0; i < rows; ++i)
              expected[i] = Int128(prices[i]) * (literal ? factor : factors[i]);
            const bool fits = std::ranges::all_of(expected, [&](Int128 n) { return lo <= n && n <= hi; });
            for (bool swap : {false, true}) {
              CHECK(TryDecimal64(expr, swap ? right : left, swap ? left : right, rows, slot) == fits);
              if (fits) CHECK(std::ranges::equal(slot.values, expected));
            }
          }
        }
      }
    }
  }
}

// The x86 backend returns the prefix it actually processed. Exercise the
// widening path directly so scalar replay cannot mask an early SIMD exit.
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
void CheckWideProductPrefix() {
  if (!__builtin_cpu_supports("avx2")) return;
  std::array<int64_t, 64> left, right, out;
  for (size_t i = 0; i < left.size(); ++i) {
    left[i] = i % 2 ? INT64_MIN : -1;
    right[i] = i % 2 ? 1 : INT64_MAX;
  }
  DecimalLanes a{reinterpret_cast<const std::byte*>(left.data()), 8, 0};
  DecimalLanes b{reinterpret_cast<const std::byte*>(right.data()), 8, 0};
  CHECK(DecimalLanesAvx2(Op::Multiply, a, b, INT64_MIN, INT64_MAX, out) == out.size());
  for (size_t i = 0; i < out.size(); ++i) CHECK(out[i] == (i % 2 ? INT64_MIN : -INT64_MAX));
  left[37] = right[37] = int64_t{1} << 32;
  CHECK(DecimalLanesAvx2(Op::Multiply, a, b, INT64_MIN, INT64_MAX, out) <= 37);
}
#endif

// A NULL in one operand or in both is one in the result, whatever number stands in its place. All others have to be right, and one
// that is too large still fails.
void CheckDecimalNulls() {
  using quixote::Type;
  GuardPage left_bits, right_bits;  // To read a byte behind the last bit is a fault.
  const auto operand = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Decimal128(19, 0), true});
  BoundExpr expr{Op::Multiply, Type::Decimal128(38, 0), true};
  expr.left = expr.right = operand;
  KernelScratch::Slot slot(std::pmr::get_default_resource());
  constexpr size_t most = 150;
  for (const size_t rows : {size_t{1}, size_t{31}, size_t{64}, size_t{67}, most}) {
    for (unsigned offset = 0; offset < 9; ++offset) {
      const unsigned other = (offset * 5 + 2) % 9;
      std::array<int64_t, most + 9> a;
      std::array<int32_t, most + 9> b;
      const auto bytes = [&](unsigned skip) { return (skip + rows + 7) / 8; };
      auto* const a_bits = reinterpret_cast<uint8_t*>(left_bits.end - bytes(offset));
      auto* const b_bits = reinterpret_cast<uint8_t*>(right_bits.end - bytes(other));
      const auto a_valid = [](size_t i) { return i % 11 != 3; };
      const auto b_valid = [](size_t i) { return i % 7 != 5; };
      for (size_t i = 0; i < offset + rows; ++i) bits::SetBitTo(a_bits, i, i >= offset && a_valid(i - offset));
      for (size_t i = 0; i < other + rows; ++i) bits::SetBitTo(b_bits, i, i >= other && b_valid(i - other));
      for (size_t i = 0; i < rows; ++i) {
        // Some products need more than 32 bits of the first number, so both ways to multiply have their turn.
        a[offset + i] = a_valid(i) ? (i % 2 ? -1 : 1) * (i / 32 % 2 ? int64_t{1} << 40 : 9000) - int64_t(i) : INT64_MIN;
        b[other + i] = b_valid(i) ? int32_t(i % 13) - 6 : INT32_MAX;
      }
      for (const auto op : {Op::Add, Op::Subtract, Op::Multiply}) {
        expr.op = op;
        for (const int nulls : {1, 2, 3}) {
          const Vector left{Vector::Decimal64, reinterpret_cast<const std::byte*>(a.data()), a_bits, offset};
          const Vector right{Vector::Decimal32, reinterpret_cast<const std::byte*>(b.data()), b_bits, other};
          const Vector three{.kind = Vector::DecimalScalar, .decimal = 3};
          const auto check = [&](const Vector& x, const Vector& y) {
            CHECK(TryDecimal64(expr, x, y, rows, slot));
            for (size_t i = 0; i < rows; ++i) {
              const bool valid = (&x == &three || a_valid(i)) && (&y == &three || b_valid(i));
              CHECK(bits::GetBit(slot.validity.data(), i) == valid);
              if (!valid) continue;
              const int64_t m = &x == &three ? 3 : a[offset + i], n = &y == &three ? 3 : b[other + i];
              CHECK(slot.values[i] == (op == Op::Add ? m + n : op == Op::Subtract ? m - n : m * n));
            }
          };
          if (nulls == 1) check(left, three);
          else if (nulls == 2) check(three, right);
          else check(left, right);
        }
      }
      // The same numbers fail if they are no NULL.
      bits::SetBitTo(a_bits, offset + rows - 1, true);
      bits::SetBitTo(b_bits, other + rows - 1, true);
      a[offset + rows - 1] = INT64_MIN;
      b[other + rows - 1] = INT32_MAX;
      CHECK(!TryDecimal64(expr, {Vector::Decimal64, reinterpret_cast<const std::byte*>(a.data()), a_bits, offset},
                          {Vector::Decimal32, reinterpret_cast<const std::byte*>(b.data()), b_bits, other}, rows, slot));
    }
  }
}

void CheckDecimalBlockBoundaries() {
  using quixote::Type;
  const auto operand = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Decimal128(38, 0), false});
  BoundExpr expr{Op::Add, operand->type, false};
  expr.left = expr.right = operand;
  KernelScratch::Slot slot(std::pmr::get_default_resource());
  std::array<Int128, 65> input;
  Vector left{Vector::Decimal128, reinterpret_cast<const std::byte*>(input.data())};
  for (auto op : {Op::Add, Op::Subtract}) {
    expr.op = op;
    for (int sign : {-1, 1}) {
      const int64_t limit = sign > 0 ? INT64_MAX : INT64_MIN;
      Vector one{.kind = Vector::DecimalScalar, .decimal = op == Op::Add ? sign : -sign};
      for (size_t row : {0U, 31U, 32U, 63U, 64U}) {
        input.fill(0);
        input[row] = Int128(limit) - sign;
        CHECK(TryDecimal64(expr, left, one, input.size(), slot));
        CHECK(slot.values[row] == limit && slot.values[(row + 1) % input.size()] == sign);
        input[row] = limit;
        CHECK(!TryDecimal64(expr, left, one, input.size(), slot));
        input[row] = Int128(limit) + sign;
        CHECK(!TryDecimal64(expr, left, one, input.size(), slot));
      }
    }
  }
}

int main() {
  RUN(CheckDecimalProducts());
  RUN(CheckDecimalNulls());
  RUN(CheckDecimalBlockBoundaries());
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  RUN(CheckWideProductPrefix());
#endif
  RUN(CheckUtf8Length());
  RUN(CheckLiteralSearch());
  RUN(CheckLiteralSearchIgnoringCase());
#if defined(QUIXOTE_TEST_SIMD_PARQUET)
  RUN(CheckPackedIndices());
#endif
#if defined(QUIXOTE_TEST_DICTIONARY_AVX2)
  RUN(CheckDictionaryGathers());
#endif
  RUN(CheckDateParts());
  RUN(CheckGroupHashes());
  RUN(CheckGroupHashSpread());
  CheckFilters<int32_t>();
  CheckFilters<int64_t>();
  RUN(CheckCompoundMask());
  RUN(CheckMaskOfOpenRows());
  RUN(CheckTextsByNumber());
  RUN(CheckTextRanges());
  RUN(CheckCompaction());
  CheckPairMasks<int32_t>();
  CheckPairMasks<int64_t>();
  RUN(CheckProducts());
}
