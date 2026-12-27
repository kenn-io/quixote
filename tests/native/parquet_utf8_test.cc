// SPDX-License-Identifier: MIT
// Text in files has to be valid UTF-8, whatever page has it and whatever query reads it. A small decoder here says what is valid.
#include "parquet_kinds.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using File = std::shared_ptr<const Bytes>;
constexpr std::array kCodings{Coding::Plain, Coding::Dictionary, Coding::EndsEarly, Coding::DeltaLength, Coding::DeltaBytes};

const std::vector<std::string> kDamage{
    "\x80", "\xff\xfe", "\xc3", "\xe2\x82", "\xf0\x9f\x98", "\xc1\xbf", "\xe2", "\xf0", "\xff",
    "\xc0\xaf", "\xe0\x9f\xbf", "\xf0\x8f\xbf\xbf",          // More bytes than the character needs.
    "\xed\xa0\x80", "\xed\xbf\xbf", "\xf4\x90\x80\x80",      // The first and the last surrogate, and the number after the last character.
    "\xf8\x88\x80\x80\x80"};
std::string Repeat(const std::string& text, size_t times) {
  std::string out;
  while (times--) out += text;
  return out;
}
bool IsText(const std::string& bytes) {
  for (size_t at = 0; at < bytes.size();) {
    const auto first = static_cast<uint8_t>(bytes[at++]);
    if (first < 0x80) continue;
    const size_t more = first >= 0xf0 ? 3 : first >= 0xe0 ? 2 : 1;
    if (first < 0xc0 || first >= 0xf8 || bytes.size() - at < more) return false;
    uint32_t character = first & (0x3f >> more);
    for (size_t i = 0; i < more; ++i) {
      const auto next = static_cast<uint8_t>(bytes[at++]);
      if (next >> 6 != 2) return false;
      character = character << 6 | (next & 0x3f);
    }
    if (character < std::array{0x80u, 0x800u, 0x10000u}[more - 1] || character > 0x10ffff || (character >= 0xd800 && character < 0xe000)) return false;
  }
  return true;
}

struct Reader {
  Session session = Session(MakeTestRuntime({.cpu_threads = 1, .io_threads = 1}));
  void Set(const File& file) { session.RegisterQuery("t", ScanParquet(session, {InMemory(file, "some.parquet")})); }
  // The first column of the answer, or nothing if a text is damaged. Any other error ends the test.
  std::optional<Cells> Ask(const std::string& sql = "SELECT name FROM t") const {
    try { return CellsOf(session.Sql(sql).Collect(), 0); }
    catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Invalid && std::string_view(error.what()).find("Parquet column \"name\" has a string that is not valid UTF-8, in file \"some.parquet\"") != std::string_view::npos);
      return {};
    }
  }
};
File Names(const Values& values, Coding coding, const PageLayout& layout = {}) {
  std::vector<int64_t> ids;
  for (size_t i = 0; i < values.size(); ++i) ids.push_back(static_cast<int64_t>(i));
  return MakeFile({Texts("name", values, coding, !std::ranges::all_of(values, [](const auto& value) { return value.has_value(); })), Integers("i", ids)}, layout);
}

void EveryDamage() {
  Reader reader;
  for (const auto& damage : kDamage) {
    CHECK(!IsText(damage));
    for (const auto coding : kCodings)
      for (const auto& value : {damage, "abc" + damage, damage + "abc", Repeat("é", 90) + damage})
        for (const bool version_2 : {false, true}) {
          reader.Set(Names({"a", std::string(200, 'b'), value, "", "c"}, coding, {.version_2 = version_2, .codec = version_2 ? Codec::ZSTD : Codec::UNCOMPRESSED}));
          CHECK(!reader.Ask() && !reader.Ask("SELECT name FROM t WHERE i = 2") && !reader.Ask("SELECT max(name) AS m FROM t"));
          CHECK(reader.Ask("SELECT i FROM t WHERE i > 2") == (Cells{Raw(int64_t{3}), Raw(int64_t{4})}));
        }
    // The same with offsets of 64 bits.
    for (const auto coding : kCodings) {
      reader.Set(MakeFile({Texts("name", {"a", damage}, coding)}, {.arrow = Schema{{{"name", Type::LargeUtf8(), false, {}}}}}));
      CHECK(reader.session.Sql("SELECT name FROM t").schema().fields[0].type == Type::LargeUtf8() && !reader.Ask());
    }
  }
}
// The entries of a dictionary are checked when it is read. So a query fails too if the entry passes no filter or belongs to no row.
void DamagedEntries() {
  Reader reader;
  for (const auto& damage : kDamage) {
    reader.Set(Names({"a", "b", "a" + damage, "b"}, Coding::Dictionary));
    for (const std::string query : {"SELECT name FROM t", "SELECT count(*) AS n FROM t WHERE name <> 'b'", "SELECT name FROM t WHERE name LIKE '%a%'", "SELECT sum(octet_length(name)) AS n FROM t", "SELECT i FROM t WHERE name = 'absent'",
                                    // A filter can run on the entries. The cast would fail on its own.
                                    "SELECT count(*) AS n FROM t WHERE substr(name, 1, 1) = 'b'", "SELECT count(*) AS n FROM t WHERE CAST(name AS INTEGER) = 1", "SELECT octet_length(name) AS n FROM t WHERE i = 0 AND upper(name) = 'A'",
                                    "SELECT name, count(*) AS n FROM t GROUP BY name", "SELECT i FROM t WHERE name IS NOT NULL ORDER BY name LIMIT 1"})
      CHECK(!reader.Ask(query));
  }
  PageParts page;
  page.count = page.rows = 2, page.encoding = format::Encoding::RLE_DICTIONARY, page.values = "\x02" + pages::Packed({0, 2}, 2);
  for (const std::string unused : {"~", "\xff"}) {
    reader.Set(OneColumn(Texts("name", {}, Coding::Plain).type, 2, DictionaryPage(pages::Encode({"a", unused, "b"}, Coding::Plain, Physical::BYTE_ARRAY), 3) + DataPage(page)));
    CHECK(reader.Ask() == (unused == "~" ? std::optional(Cells{"a", "b"}) : std::nullopt));
  }
}
// The check takes 64 texts at a time.
void EveryRowOfABatch() {
  Reader reader;
  for (const auto coding : kCodings)
    for (const size_t row : {0, 1, 63, 64, 127, 128, 129}) {
      Values values;
      for (int i = 0; i < 130; ++i) values.push_back("value " + std::to_string(i));
      reader.Set(Names(values, coding));
      CHECK(reader.Ask() == values);
      values[row] = "\xe2\x82";
      reader.Set(Names(values, coding));
      CHECK(!reader.Ask());
    }
}
// Together the bytes of two values are valid, also with an empty text or a NULL between them.
void CharactersAcrossTwoValues() {
  Reader reader;
  for (const auto coding : kCodings)
    for (const size_t before : {0, 1, 63})
      for (const auto& between : {Values{}, Values{""}, Values{std::nullopt}, Values{"", std::nullopt}})
        for (const auto& [first, second] : {std::pair<std::string, std::string>{"a\xc3", "\xa9""b"}, {"\xe2\x82", "\xac"}, {std::string(200, 'x') + "\xf0\x9f", "\x98\x80"}, {"\xc3", Repeat("\xa9", 9000)}}) {
          CHECK(IsText(first + second.substr(0, second.size() > 5 ? 1 : second.size())));
          Values values(before, "a");
          values.emplace_back(first);
          values.insert(values.end(), between.begin(), between.end());
          values.emplace_back(second), values.emplace_back("b");
          reader.Set(Names(values, coding));
          CHECK(!reader.Ask());
        }
}

// The check has separate code for ASCII, for characters of two bytes and for longer ones, and for each kind of processor. So damage
// and whole characters end at or cross the end of a block of 64 bytes, between texts of each kind.
std::string AnyText(Random& random) {
  static const std::vector<std::string> whole{"a", std::string(40, 'x'), "é", Repeat("ж", 20), "жизнь ", "€", Repeat("“", 12), "😀", "\x7f\xc2\x80\xdf\xbf\xe0\xa0\x80\xed\x9f\xbf\xee\x80\x80\xef\xbf\xbf\xf0\x90\x80\x80\xf4\x8f\xbf\xbf"};
  std::vector<std::string> pieces;
  for (auto count = 1 + random() % 13; count; --count) pieces.push_back(whole[random() % whole.size()]);
  if (random() % 5 < 3) pieces.insert(pieces.begin() + static_cast<std::ptrdiff_t>(random() % (pieces.size() + 1)), kDamage[random() % kDamage.size()]);
  std::string out;
  for (const auto& piece : pieces) out += piece;
  return out;
}
void TextsAgainstADecoder() {
  std::vector<std::string> texts;
  for (const auto& [first, fill] : {std::pair<std::string, std::string>{"", "a"}, {"", "é"}, {"", "€"}, {"€", "é"}})
    for (size_t start = 60; start < 65; ++start) {
      const auto room = start - first.size();
      const auto before = first + std::string(room % fill.size(), 'a') + Repeat(fill, room / fill.size());
      auto middles = kDamage;
      middles.insert(middles.end(), {"é", "€", "😀"});
      for (const auto& middle : middles)
        for (const auto& after : {std::string(), std::string(70, 'b'), Repeat("é", 40), Repeat("€", 30)}) texts.push_back(before + middle + after);
    }
  Random random(3);
  for (int i = 0; i < 1500; ++i) texts.push_back(AnyText(random));
  Reader reader;
  size_t valid = 0;
  for (size_t i = 0; i < texts.size(); ++i) {
    reader.Set(Names({"ok", texts[i], "ok"}, kCodings[i % 3 ? 0 : i / 3 % kCodings.size()]));
    const auto got = reader.Ask();
    valid += IsText(texts[i]);
    CHECK(got == (IsText(texts[i]) ? std::optional(Cells{"ok", texts[i], "ok"}) : std::nullopt));
  }
  CHECK(valid > 300 && texts.size() - valid > 300);
  // One check runs across several entries and the lengths between them.
  std::array<int, 2> seen{};
  for (int i = 0; i < 500; ++i) {
    Values values;
    for (int k = 0; k < 6; ++k) {
      const auto text = AnyText(random);
      values.push_back(IsText(text) || random() % 10 < 3 ? text : "ok");
    }
    const bool all = std::ranges::all_of(values, [](const auto& value) { return IsText(*value); });
    ++seen[all];
    reader.Set(Names(values, Coding::Dictionary));
    CHECK(reader.Ask() == (all ? std::optional(values) : std::nullopt));
  }
  CHECK(seen[0] > 50 && seen[1] > 50);
}

// Entries that are longer than the block that is checked at a time stand among short ones. The bytes of a length such as 128 or
// 65,535 are no text themselves.
void LargeDictionaries() {
  std::vector<std::string> good{"", "a", "é", "\x7f", std::string(40000, 'x'), Repeat("é", 20000)};
  for (size_t n = 120; n < 136; ++n) good.push_back(std::string(n, 'y') + "😀");
  for (int i = 0; i < 3000; ++i) good.push_back("plain " + std::to_string(i));
  for (const size_t length : {128, 255, 8188, 8189, 8187, 65535, 8192, 200}) good.push_back(std::string(length, static_cast<char>('c' + good.size() % 20)));
  good.push_back(Repeat("é", 4094));
  Reader reader;
  for (const auto codec : {Codec::UNCOMPRESSED, Codec::ZSTD}) {
    const Values values(good.begin(), good.end());
    reader.Set(Names(values, Coding::Dictionary, {.codec = codec}));
    CHECK(reader.Ask() == values);
    for (const size_t at : {size_t{0}, size_t{1500}, values.size()}) {
      auto bad = values;
      bad.insert(bad.begin() + static_cast<std::ptrdiff_t>(at), std::string(9000, 'z') + "\xe2\x82");
      reader.Set(Names(bad, Coding::Dictionary, {.codec = codec}));
      CHECK(!reader.Ask("SELECT i FROM t WHERE name = 'a'"));
    }
  }
}

// A filter or a length alone does not always check a text, but then its answer is right all the same.
void AnswersWithoutTheText() {
  constexpr size_t kRows = 6000, kBad = 4321;
  for (const bool nulls : {false, true}) {
    Values values;
    for (size_t i = 0; i < kRows; ++i)
      values.push_back(nulls && i % 7 == 0 ? std::nullopt : std::optional(std::to_string(i % 700) + " straße " + Repeat("жизнь ", i % 5) + std::string(i % 150, 'x') + (i == kBad ? "\xff\xfe" : "")));
    const auto count = [&](const auto& meets, bool lengths) {
      int64_t sum = 0;
      for (const auto& value : values) if (value && meets(*value)) sum += lengths ? static_cast<int64_t>(value->size()) : 1;
      return Cells{Raw(sum)};
    };
    const auto all = [](const std::string&) { return true; };
    const auto some = [](const std::string& text) { return text.find("xxx") != text.npos; };
    const auto late = [](const std::string& text) { return text >= "3"; };
    const std::pair<std::string, Cells> queries[] = {{"SELECT count(*) AS n FROM t WHERE name LIKE '%xxx%'", count(some, false)}, {"SELECT count(*) AS n FROM t WHERE name <> 'x'", count(all, false)},
                                                     {"SELECT CAST(sum(octet_length(name)) AS BIGINT) AS n FROM t WHERE name LIKE '%xxx%'", count(some, true)}, {"SELECT CAST(sum(octet_length(name)) AS BIGINT) AS n FROM t", count(all, true)},
                                                     {"SELECT count(*) AS n FROM t WHERE name >= '3'", count(late, false)}};
    for (const auto coding : kCodings)
      for (const size_t threads : {1, 4}) {
        Reader reader{Session(MakeTestRuntime({.cpu_threads = threads}))};
        reader.Set(Names(values, coding, {.group_rows = 1500, .page_rows = 110, .version_2 = nulls}));
        for (size_t q = 0; q < std::size(queries); ++q) {
          const auto got = reader.Ask(queries[q].first);
          CHECK(!got || *got == queries[q].second);
          CHECK(!got || coding != Coding::Dictionary);
          // A check of the first four would slow down searches in long texts.
          if (q < 4 && (coding == Coding::Plain || coding == Coding::DeltaLength)) CHECK(got);
        }
        CHECK(!reader.Ask());
      }
  }
}

// Bytes are no text, so nobody checks them.
void BytesAreNotChecked() {
  Values values(kDamage.begin(), kDamage.end());
  for (int i = 0; i < 300; ++i) values.push_back(Repeat(std::string{static_cast<char>(i), '\xff', '\xc3'}, static_cast<size_t>(i % 60)));
  for (const auto& type : {Type::Binary(), Type::LargeBinary()})
    for (const auto coding : kCodings) {
      auto column = Texts("name", values, coding);
      column.type.__isset.converted_type = false;
      Reader reader;
      reader.Set(MakeFile({column}, {.page_rows = 40, .arrow = Schema{{{"name", type, false, {}}}}}));
      CHECK(reader.session.Sql("SELECT name FROM t").schema().fields[0].type == type && reader.Ask() == values);
    }
}

void OneBadFileAmongSeveral() {
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({.cpu_threads = threads}));
    std::vector<ParquetFile> files;
    for (const std::string name : {"a", "bad", "c"}) files.push_back(InMemory(Names({"x", name == "bad" ? "\xff" : "y"}, Coding::Plain), name + ".parquet"));
    session.RegisterQuery("t", ScanParquet(session, files));
    CHECK(Fails(ErrorCode::Invalid, [&] { session.Sql("SELECT max(name) AS m FROM t").Collect(); }).find("in file \"bad.parquet\"") != std::string::npos);
  }
}
}  // namespace

int main() {
  RUN(EveryDamage());
  RUN(DamagedEntries());
  RUN(EveryRowOfABatch());
  RUN(CharactersAcrossTwoValues());
  RUN(TextsAgainstADecoder());
  RUN(LargeDictionaries());
  RUN(AnswersWithoutTheText());
  RUN(BytesAreNotChecked());
  RUN(OneBadFileAmongSeveral());
}
