// SPDX-License-Identifier: MIT
// Dictionaries with entries that their type cannot have, and pages with the number of an entry that is not there. A page of numbers
// can have wrong ones as well. A damaged value is an error if a query reads it, and else nobody has to notice it.
#include "parquet_kinds.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using Lines = std::vector<std::string>;

struct Reader {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({.cpu_threads = 1});
  Session session = Session(runtime);
  void Set(const std::shared_ptr<const Bytes>& file) { session.RegisterQuery("t", ScanParquet(session, {InMemory(file)})); }
  Cells Ask(const std::string& sql) const { return CellsOf(session.Sql(sql).Collect(), 0); }
  void Refuses(const std::string& sql, const std::string& error) const {
    const auto message = Fails(ErrorCode::Invalid, [&] { session.Sql(sql).Collect(); });
    if (message.find(error) == message.npos) std::fprintf(stderr, "%s: \"%s\" and not \"%s\"\n", sql.c_str(), message.c_str(), error.c_str());
    CHECK(message.find(error) != message.npos);
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  }
};

// INT32 stores the numbers of one and two bytes, so a file can have larger ones.
void NumbersThatDoNotFitTheirType() {
  Reader reader;
  const std::string error = "exceeds annotated width";
  for (const auto& [name, low, high] : {std::tuple{"TINYINT", -128, 127}, {"UTINYINT", 0, 255}, {"SMALLINT", -32768, 32767}, {"USMALLINT", 0, 65535}}) {
    auto type = std::ranges::find(Kinds(), name, &Kind::name)->type;
    type.__set_name("n");
    const auto raw = [](int32_t value) { return std::optional(Raw(value)); };
    for (const int32_t bad : {low - 1, high + 1, INT32_MIN, INT32_MAX}) {
      if (bad == INT32_MIN && low == 0) continue;  // As an unsigned number, it is INT32_MAX + 1.
      for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::Deltas, Coding::Split})
        for (size_t at = 0; at < 6; ++at) {
          Values values;
          for (int i = 0; i < 6; ++i) values.push_back(raw(1 + i % 3));
          reader.Set(MakeFile({{type, values, coding}}));
          CHECK(reader.Ask("SELECT CAST(sum(n) AS BIGINT) AS n FROM t") == Cells{Raw(int64_t{12})});
          values[at] = raw(bad);
          reader.Set(MakeFile({{type, values, coding}}));
          reader.Refuses("SELECT n FROM t", error);
        }
      // A run of the bad entry, which is no list of numbers for the reader.
      reader.Set(MakeFile({{type, Values(8, raw(bad)), Coding::Dictionary}}, {.runs = true}));
      reader.Refuses("SELECT n FROM t", error);
      // Both pages use one dictionary. The last row alone has the bad entry, and the filter leaves it out.
      reader.Set(MakeFile({{type, {raw(1), raw(1), raw(1), raw(bad)}, Coding::Dictionary}, Integers("keep", {1, 1, 1, 0})}, {.page_rows = 2}));
      reader.Refuses("SELECT n FROM t", error);
      CHECK(reader.Ask("SELECT CAST(n AS BIGINT) AS n FROM t WHERE keep = 1") == Cells(3, Raw(int64_t{1})));
    }
  }
}

// Of three entries, the fourth is not there, although two bits can name it. Also if it is in a row that the filter leaves out.
void EntriesThatAreNotThere() {
  Reader reader;
  Random random(4);
  const std::string error = "dictionary index out of bounds";
  for (const auto& kind : Kinds()) {
    if (kind.read == Type::Boolean) continue;
    auto type = kind.type;
    type.__set_name("n");
    std::vector<std::string> entries;
    while (entries.size() < 3) entries.push_back(kind.any(random));
    const auto dictionary = DictionaryPage(pages::Encode(entries, Coding::Plain, type.type), 3);
    const auto file = [&](const std::vector<uint64_t>& ids, bool runs, bool version_2) {
      PageParts page;
      page.count = page.rows = static_cast<int32_t>(ids.size()), page.encoding = format::Encoding::RLE_DICTIONARY;
      page.values = "\x02" + (runs ? pages::Hybrid(ids, 2) : pages::Packed(ids, 2));
      return OneColumn(type, page.count, dictionary + DataPage(page, version_2));
    };
    for (const bool version_2 : {false, true}) {
      std::vector<uint64_t> ids;
      Cells expected;
      for (uint64_t i = 0; i < 1028; ++i) ids.push_back(i * 7 % 3), expected.push_back(kind.result(entries[ids.back()]));
      reader.Set(file(ids, false, version_2));
      CHECK(reader.Ask("SELECT n FROM t") == expected);
      // The last group of eight has only four rows, and what is behind them does not count.
      auto padded = ids;
      padded.insert(padded.end(), {3, 3, 3, 3});
      PageParts page;
      page.count = page.rows = 1028, page.encoding = format::Encoding::RLE_DICTIONARY, page.values = "\x02" + pages::Packed(padded, 2);
      reader.Set(OneColumn(type, 1028, dictionary + DataPage(page, version_2)));
      CHECK(reader.Ask("SELECT n FROM t") == expected);
      for (const size_t at : {size_t{0}, size_t{500}, ids.size() - 1}) {
        auto bad = ids;
        bad[at] = 3;
        reader.Set(file(bad, false, version_2));
        reader.Refuses("SELECT n FROM t", error);
        reader.Refuses("SELECT max(n) AS m FROM t", error);
      }
      reader.Set(file(std::vector<uint64_t>(16, 3), true, version_2));
      reader.Refuses("SELECT n FROM t", error);
      reader.Set(file(std::vector<uint64_t>(16, 2), true, version_2));
      CHECK(reader.Ask("SELECT n FROM t") == Cells(16, kind.result(entries[2])));
    }
  }
}

// The same with rows that are NULL, which have no number in the page.
void NumbersBehindTheLastValue() {
  Reader reader;
  const auto type = PageType("n", Physical::INT64, true);
  const auto dictionary = DictionaryPage(pages::Encode({Raw(int64_t{10}), Raw(int64_t{20}), Raw(int64_t{30})}, Coding::Plain, Physical::INT64), 3);
  for (const bool version_2 : {false, true}) {
    PageParts page;
    page.count = page.rows = 12, page.nulls = 2, page.encoding = format::Encoding::RLE_DICTIONARY;
    page.definition = pages::Packed({1, 1, 0, 1, 1, 1, 1, 1, 1, 1, 0, 1}, 1);
    const auto file = [&](uint64_t last) {
      page.values = "\x02" + pages::Packed({0, 1, 2, 2, 1, 0, 0, 1, 2, last, 3, 3, 3, 3, 3, 3}, 2);
      return OneColumn(type, 12, dictionary + DataPage(page, version_2));
    };
    const auto raw = [](int64_t value) { return std::optional(Raw(value)); };
    reader.Set(file(0));
    CHECK(reader.Ask("SELECT n FROM t") == (Cells{raw(10), raw(20), std::nullopt, raw(30), raw(30), raw(20), raw(10), raw(10), raw(20), raw(30), std::nullopt, raw(10)}));
    reader.Set(file(3));
    reader.Refuses("SELECT n FROM t", "dictionary index out of bounds");
  }
}

// The header of a page begins with the end of its fields.
void PagesWithoutAHeader() {
  Reader reader;
  for (const bool version_2 : {false, true}) {
    auto column = Integers("n", {2, 3, 1});
    column.coding = Coding::Dictionary;
    std::vector<PagePlace> places;
    const auto file = MakeFile({column}, {.version_2 = version_2}, &places);
    reader.Set(file);
    CHECK(reader.Ask("SELECT n FROM t").size() == 3);
    for (const size_t at : {size_t{4}, places.at(0).offset}) {  // The dictionary is behind the four bytes at the start.
      auto damaged = std::make_shared<Bytes>(*file);
      damaged->at(at) = std::byte{0};
      reader.Set(damaged);
      reader.Refuses("SELECT n FROM t", "");
    }
  }
}

// The number of entries in the header of a dictionary and the lengths in it have to fit together.
void WrongCountsOfTexts() {
  Reader reader;
  const auto type = Texts("n", {}, Coding::Plain).type;
  PageParts page;
  page.count = page.rows = 3, page.encoding = format::Encoding::RLE_DICTIONARY, page.values = "\x01" + pages::Packed({0, 1, 0}, 1);
  const auto entries = pages::Encode({"aa", "bb"}, Coding::Plain, Physical::BYTE_ARRAY);
  for (const auto& [count, length, error] : {std::tuple{2, 2, ""}, {1, 2, "trailing PLAIN string data"}, {3, 2, "invalid PLAIN string length"}, {2, 9, "truncated PLAIN string"}, {4, 1, "invalid PLAIN string count"}, {2, 1, "trailing PLAIN string data"}}) {
    auto wrong = entries;
    wrong[6] = static_cast<char>(length);
    reader.Set(OneColumn(type, 3, DictionaryPage(wrong, count) + DataPage(page)));
    for (const std::string sql : {"SELECT n FROM t", "SELECT count(*) AS c FROM t WHERE n <> 'a'", "SELECT sum(octet_length(n)) AS c FROM t"}) {
      if (*error) reader.Refuses(sql, error);
      else CHECK(reader.Ask(sql).size() > 0);
    }
  }
}

// A text behind the rows that a filter leaves is checked with its page.
void DamageInRowsThatAreLeftOut() {
  Reader reader;
  for (const auto& [length, error] : {std::pair{7, "truncated PLAIN string"}, {5, "trailing PLAIN string data"}})
    for (const auto coding : {Coding::Plain, Coding::Dictionary})
      for (const bool version_2 : {false, true}) {
        auto file = std::make_shared<Bytes>(*MakeFile({Integers("i", {0, 1, 2, 3}), Texts("n", {"one", "", "one", "broken"}, coding)}, {.version_2 = version_2}));
        const std::string_view bytes(reinterpret_cast<const char*>(file->data()), file->size());
        file->at(bytes.find("broken") - 4) = static_cast<std::byte>(length);
        reader.Set(file);
        reader.Refuses("SELECT n FROM t", error), reader.Refuses("SELECT n FROM t WHERE i < 2", error);
      }
}
}  // namespace

int main() {
  RUN(NumbersThatDoNotFitTheirType());
  RUN(EntriesThatAreNotThere());
  RUN(NumbersBehindTheLastValue());
  RUN(PagesWithoutAHeader());
  RUN(WrongCountsOfTexts());
  RUN(DamageInRowsThatAreLeftOut());
}
