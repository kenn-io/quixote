// SPDX-License-Identifier: MIT
// Scans give stages with long texts fewer rows at a time. A dictionary page is small, but a batch of its rows is not. Each row group
// here needs more than the limit if all of its rows are taken at once, which one thread alone would do. All threads together have an
// eighth of the limit in the making, beside a page and a dictionary for each.
#include <algorithm>
#include <atomic>
#include <functional>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "parquet/column.h"
#include "parquet_pages.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using File = std::shared_ptr<const Bytes>;
using Lines = std::vector<std::string>;
using Text = std::function<std::string(size_t)>;
using Values = std::vector<std::optional<std::string>>;
constexpr uint64_t M = 1 << 20;
constexpr size_t kLetters = 4096, kGroup = 4096, kRows = 4 * kGroup;  // 16 MiB a row group.

std::string Repeat(const std::string& text, size_t times) {
  std::string out;
  out.reserve(text.size() * times);
  while (times--) out += text;
  return out;
}
std::string Letters(size_t i, size_t length = kLetters) { return std::string(length, static_cast<char>('a' + i % 26)); }
std::string Word(size_t i) { return "w" + std::to_string(i % 90); }

PageColumn Column(const std::string& name, size_t rows, const Text& text, Coding coding = Coding::Dictionary, bool nullable = false) {
  Values values;
  for (size_t i = 0; i < rows; ++i) values.push_back(text(i));
  return Texts(name, std::move(values), coding, nullable);
}
PageColumn Counting(const std::string& name, size_t rows, const std::function<int64_t(size_t)>& number = [](size_t i) { return static_cast<int64_t>(i); }) {
  std::vector<int64_t> values;
  for (size_t i = 0; i < rows; ++i) values.push_back(number(i));
  return Integers(name, values);
}
// The number i of each row, and the text s. The footer says how long the texts of a row group are, as that of most writers does.
const PageLayout kLayout{.group_rows = kGroup, .text_sizes = true};
File Make(const Text& text, size_t rows = kRows, const PageLayout& layout = kLayout, Coding coding = Coding::Dictionary) {
  return MakeFile({Counting("i", rows), Column("s", rows, text, coding)}, layout);
}

struct Result {
  Lines rows;
  std::vector<uint64_t> batches;  // The rows of each.
};
class Engine {
 public:
  explicit Engine(size_t threads) : session_(MakeTestRuntime({.cpu_threads = threads, .io_threads = 1, .memory_limit = 8ULL << 30}), 4ULL << 30) {}
  Query Sql(const std::string& sql, const std::vector<File>& files, const std::map<std::string, File>& more = {}) const {
    const auto scan = [&](const std::vector<File>& all) {
      std::vector<ParquetFile> inputs;
      for (const auto& file : all) inputs.push_back(InMemory(file));
      return ScanParquet(session_, std::move(inputs));
    };
    std::map<std::string, Query> tables{{"t", scan(files)}};
    for (const auto& [name, file] : more) tables.emplace(name, scan({file}));
    return session_.Sql(sql, tables);
  }
  // The consumer keeps all batches.
  static Result Stream(const Query& query, uint64_t limit = 12 * M) {
    auto stream = query.Stream({.memory_limit = limit});
    std::vector<Batch> batches;
    while (auto batch = stream.Next()) batches.push_back(std::move(*batch));
    Result out;
    for (const auto& batch : batches) out.batches.push_back(batch.num_rows());
    out.rows = Rows(Table::FromBatches(stream.schema(), std::move(batches)));
    return out;
  }
  Result Stream(const std::string& sql, const std::vector<File>& files, uint64_t limit = 12 * M) const { return Stream(Sql(sql, files), limit); }
  // Without an ORDER BY: the rows of a file keep their order.
  void Check(const std::vector<File>& files, const std::string& value, const std::string& condition, const std::function<std::optional<std::string>(size_t)>& expected,
             uint64_t limit = 12 * M, size_t rows = kRows) const {
    Lines want;
    for (size_t i = 0; i < rows; ++i)
      if (const auto text = expected(i)) want.push_back(std::to_string(i) + "|" + *text);
    CHECK(Stream("SELECT i, " + value + " AS x FROM t " + condition, files, limit).rows == want);
  }
  // The rows, and how many rows and batches the filter got.
  std::pair<Lines, OperatorProfile> Filtered(const std::string& sql, const std::vector<File>& files, uint64_t limit) const {
    const auto table = Sql(sql, files).Collect({.memory_limit = limit, .profile = true});
    const auto profile = table.profile();
    CHECK(profile && std::ranges::count(profile->operators, "Filter", &OperatorProfile::name) == 1);
    return {Rows(table), *std::ranges::find(profile->operators, "Filter", &OperatorProfile::name)};
  }

 private:
  Session session_;
};

// --- Whole columns of long texts. ---

void BeforeOtherStages(size_t threads) {
  const Engine engine(threads);
  const auto file = Make([](size_t i) { return Letters(i); });
  engine.Check({file}, "s", "", [](size_t i) { return Letters(i); });
  const auto few = MakeFile({Counting("i", kRows / 16, [](size_t i) { return static_cast<int64_t>(16 * i); })});
  auto joined = Engine::Stream(engine.Sql("SELECT a.i, x FROM (SELECT i, concat(s, 'x') AS x FROM t) AS a JOIN few USING (i)", {file}, {{"few", few}}), 16 * M).rows;
  Lines want;
  for (size_t i = 0; i < kRows; i += 16) want.push_back(std::to_string(i) + "|" + Letters(i) + "x");
  std::ranges::sort(joined), std::ranges::sort(want);
  CHECK(joined == want);
  want.clear();
  for (size_t i = 5333; i < 6033; ++i) want.push_back(std::to_string(i) + "|" + Letters(i) + "x");
  CHECK(engine.Stream("SELECT i, concat(s, 'x') AS x FROM t LIMIT 700 OFFSET 5333", {file}).rows == want);
  engine.Check({file}, "octet_length(s)", "WHERE length(s) < i", [](size_t i) { return i > kLetters ? std::optional(std::to_string(kLetters)) : std::nullopt; });
}

// As older writers leave it. Then the entries of the dictionary tell how long the texts are.
void AFooterWithoutTheSizeOfTheTexts(size_t threads) {
  const Engine engine(threads);
  const auto file = Make([](size_t i) { return Letters(i); }, kRows, {.group_rows = kGroup});
  engine.Check({file}, "s", "", [](size_t i) { return Letters(i); });
  engine.Check({file}, "concat(s, 'x')", "WHERE i % 4 <> 1", [](size_t i) { return i % 4 != 1 ? std::optional(Letters(i) + "x") : std::nullopt; });
}

// Pages without a dictionary, each of which has 4 MiB of texts.
void PagesOfPlainTexts(size_t threads) {
  const Engine engine(threads);
  const auto file = Make([](size_t i) { return Letters(i); }, kRows, {.group_rows = kGroup, .page_rows = 1024, .text_sizes = true}, Coding::Plain);
  engine.Check({file}, "concat(s, 'x')", "", [](size_t i) { return Letters(i) + "x"; }, 12 * M * std::max<size_t>(1, threads / 2));
}

// The first batches say nothing about later row groups, and neither do other files.
void TextsThatGetLonger(size_t threads) {
  const Engine engine(threads);
  const auto text = [](size_t i) { return i / kGroup % 2 ? Letters(i) : Word(i); };
  engine.Check({Make(text)}, "concat(s, 'x')", "", [&](size_t i) { return text(i) + "x"; });
  std::vector<File> files;
  for (size_t f = 0; f < kRows; f += kGroup)
    files.push_back(MakeFile({Counting("i", kGroup, [&](size_t i) { return static_cast<int64_t>(f + i); }), Column("s", kGroup, [&](size_t i) { return text(f + i); })}, kLayout));
  engine.Check(files, "concat(s, 'x')", "", [&](size_t i) { return text(i) + "x"; });
}

// The column of the second text is read late, only for the rows that the first condition leaves.
void AFilterOnASecondText(size_t threads) {
  const auto file = MakeFile({Counting("i", kRows), Column("a", kRows, [](size_t) { return "yes"; }), Column("s", kRows, [](size_t i) { return Letters(i); })}, kLayout);
  Engine(threads).Check({file}, "s", "WHERE a LIKE '%yes%' AND s NOT LIKE '%never%'", [](size_t i) { return Letters(i); });
}

// Nobody waits for room here, so it has to be there for every thread. A share is 3 MiB, and a row makes 6 MiB.
void ARowThatIsTooLargeForAShare(size_t threads) {
  const auto text = [](size_t i) { return Letters(i, 3 << 19); };
  const auto got = Engine(threads).Stream("SELECT i, concat(s, s) AS x FROM t", {Make(text, 24, {.group_rows = 3, .text_sizes = true})}, 24 * threads * M);
  CHECK(got.batches == std::vector<uint64_t>(24, 1));
  for (size_t i = 0; i < 24; ++i) CHECK(got.rows[i] == std::to_string(i) + "|" + text(i) + text(i));
}

// The rows of the first groups are as long as the padding, so their results do not show it.
void APaddingCountsAfterManyResults() {
  constexpr size_t first = 8 * kGroup, rows = first + kGroup;
  const auto text = [](size_t i) { return i < first ? std::string(kLetters, 'z') : "a"; };
  Engine(1).Check({Make(text, rows)}, "rpad(s, " + std::to_string(kLetters) + ", 'x')", "", [&](size_t i) { return i < first ? text(i) : "a" + std::string(kLetters - 1, 'x'); }, 12 * M, rows);
}

// The product of these counts is not a finite number.
void AbsurdCountsThatCancelOut() {
  std::string value = "s";
  for (int i = 0; i < 18; ++i) value = "repeat(" + value + ", 1000000000000000000)";
  Engine(1).Check({Make([](size_t) { return ""; }, 100)}, "repeat(" + value + ", 0)", "", [](size_t) { return ""; }, 12 * M, 100);
}

// --- Entries of a dictionary. ---

// The mean of the two entries is 1 MiB, but the rows that the filter keeps are short.
void ALongEntryThatNoRowOfTheResultHas() {
  constexpr size_t rows = 100'000;
  const Engine engine(1);
  const auto file = MakeFile({Counting("i", rows), Column("w", rows, Word), Column("s", rows, [](size_t i) { return i ? "ok" : std::string(2 * M, '-'); })}, {.text_sizes = true});
  for (const std::string condition : {"s = 'ok'", "upper(s) = 'OK'"})
    for (const std::string columns : {"i", "i, w", "i, s"}) {
      const auto got = engine.Stream("SELECT " + columns + " FROM t WHERE " + condition, {file}, 64 * M);
      CHECK(got.rows.size() == rows - 1 && got.batches.size() < 300);
      for (size_t i = 1; i < rows; ++i) CHECK(got.rows[i - 1] == std::to_string(i) + (columns == "i" ? "" : columns == "i, w" ? "|" + Word(i) : "|ok"));
    }
}
// The texts of all rows would be 64 MiB. As they are not made, one batch is enough.
void OneLongEntryOfWhichOnlyTheLengthIsRead() {
  constexpr size_t rows = 64;
  const auto got = Engine(1).Stream("SELECT octet_length(s) AS x FROM t WHERE length(s) > 5", {Make([](size_t) { return std::string(M, 'a'); }, rows)});
  CHECK(got.rows == Lines(rows, std::to_string(M)) && got.batches.size() < 10);
}
// The rows before took nothing, and each of these entries makes 1 MiB.
void LongEntriesAfterACheapDictionary() {
  const auto text = [](size_t i) {
    auto number = std::to_string(i % 32);
    return i < 8 * kGroup ? "x" : Repeat(std::string(4 - number.size(), '0') + number, 256);
  };
  Lines want;
  for (size_t i = 8 * kGroup + 1; i < 9 * kGroup; i += 32) want.push_back(std::to_string(i));
  // 0010 0010 has 0001 across two of its numbers, and so have others.
  std::erase_if(want, [&](const std::string& i) { return text(std::stoull(i)).find("0001") == std::string::npos; });
  for (size_t i = 8 * kGroup; i < 9 * kGroup; ++i)
    if (i % 32 != 1 && text(i).find("0001") != std::string::npos) want.push_back(std::to_string(i));
  std::ranges::sort(want, {}, [](const std::string& i) { return std::stoull(i); });
  CHECK(Engine(1).Stream("SELECT i FROM t WHERE repeat(s, 1024) LIKE '%0001%'", {Make(text, 9 * kGroup)}).rows == want);
}
// Each entry of a dictionary is tested once. All 512 together would make 16 MiB.
void AConditionThatMakesLongTextsOfTheEntries(size_t threads) {
  const auto file = Make([](size_t i) { return Repeat(std::to_string(1000 + i % 512), 256); });
  Lines want;
  for (size_t i = 0; i < kRows; ++i)
    if (Repeat(std::to_string(1000 + i % 512), 2).find("1511") != std::string::npos) want.push_back(std::to_string(i));
  CHECK(Engine(threads).Stream("SELECT i FROM t WHERE repeat(s, 32) LIKE '%1511%'", {file}).rows == want);
}
// Some encodings are searched in the page, others are decoded for it.
void OnlyTheLengthOfATextThatIsSearched() {
  for (const auto coding : {Coding::DeltaBytes, Coding::Plain, Coding::Dictionary})
    Engine(1).Check({Make([](size_t) { return std::string(kLetters, 'a'); }, kGroup, kLayout, coding)}, "octet_length(s)", "WHERE s LIKE '%a%'",
                    [](size_t) { return std::to_string(kLetters); }, (coding == Coding::Dictionary ? 12 : 24) * M, kGroup);
}

// --- Rows that a filter drops. ---

// A filter leaves rows in every tenth page. The others are not loaded, so there are no texts to look at.
void PagesWithoutANeededRow(size_t threads) {
  constexpr size_t rows = 20'000, page = 100;
  const auto text = [](size_t i) { return i % 7 == 3 ? std::nullopt : std::optional(i % 3 ? Letters(i, 200 + i % 50) : Word(i)); };
  Values values;
  Lines want;
  for (size_t i = 0; i < rows; ++i) {
    values.push_back(text(i));
    if (i / page % 10 == 4 && i % 11 != 5) want.push_back(std::to_string(i) + "|" + text(i).value_or("null"));
  }
  for (const auto coding : {Coding::Plain, Coding::Dictionary})
    for (const bool index : {false, true}) {
      const auto file = MakeFile({Counting("i", rows), Texts("s", values, coding, true)}, {.group_rows = rows / 2, .page_rows = page, .text_sizes = true, .index = index});
      // The limit is small enough for a look at each text.
      CHECK(Engine(threads).Stream("SELECT i, coalesce(s, 'null') AS s FROM t WHERE i // 100 % 10 = 4 AND i % 11 <> 5", {file}, 6 * M).rows == want);
    }
}

// As over tables: at most one row of 200,001 makes 1 or 2 MB. The rows before it and behind it are dropped.
void DroppedRowsAreNotTakenOneByOne(size_t threads) {
  constexpr size_t at = 100'000, last = 2 * at;
  const auto file = MakeFile({Counting("i", last + 1), Column("s", last + 1, [](size_t) { return "ab"; }), Counting("c", last + 1, [](size_t i) { return i == at ? 1'000'000 : 1; })},
                             {.text_sizes = true, .group_ends = {at, at + 1}});
  const auto row = [](size_t i, size_t length) { return std::to_string(i) + "|" + std::to_string(length); };
  const std::tuple<std::string, std::string, Lines> cases[] = {
      {"repeat(s, c)", "i IN (100000, 200000)", {row(at, 2'000'000), row(last, 2)}},              // A long result.
      {"s", "length(repeat(s, c)) > 1000 OR i = 200000", {row(at, 2), row(last, 2)}},             // A long text in the filter.
      {"repeat(s, 1000000)", "i = 100000 AND c > 1", {row(at, 2'000'000)}},                       // A large constant.
      {"rpad(s, 500000, '-')", "i = 100000 AND c > 1", {row(at, 500'000)}}};                      // A large padding.
  const Engine engine(threads);
  for (const auto& [value, condition, want] : cases) {
    auto [got, filter] = engine.Filtered("SELECT i, length(" + value + ") AS n FROM t WHERE " + condition, {file}, 48 * threads * M);
    std::ranges::sort(got);
    CHECK(got == want);
    // This holds in whatever order the threads run. Batches of short rows get larger each time a thread finishes one of the latest
    // size, so each thread finishes only a few small ones.
    CHECK(filter.rows_in == last + 1 && filter.batches_in < 300 + 60 * threads);
  }
}
// The first row makes 2 MB, so the next batches would be small. But the filter needs only the last of 20 pages.
void RowsThatThePageIndexExcludes() {
  constexpr size_t rows = 20'000;
  auto numbers = Counting("i", rows);
  numbers.statistics = true;
  const auto file = MakeFile({numbers, Column("s", rows, [](size_t) { return "ab"; }, Coding::Plain), Counting("c", rows, [](size_t i) { return i ? 1 : 1'000'000; })},
                             {.page_rows = 1000, .text_sizes = true, .index = true, .group_ends = {1}});
  const auto [got, filter] = Engine(1).Filtered("SELECT i, length(repeat(s, c)) AS n FROM t WHERE i IN (0, 19999)", {file}, 48 * M);
  CHECK((got == Lines{"0|2000000", "19999|2"}) && filter.rows_in == rows && filter.batches_in < 100);
}
// The filter has tested thousands of rows at once when one of them makes 2 MB. The pages of z end before and behind that row, so it is
// a batch of its own. None of the other tested rows is left.
void RowsThatAFilterHasDropped() {
  constexpr size_t rows = 60'000, at = 41'000;
  auto z = Column("z", rows, [](size_t i) { return i == at - 1 || i == at ? std::string(100'000, '-') : "z"; }, Coding::Plain);
  z.page_rows = 12'000;
  z.page_ends = {at, at + 1};
  const auto file = MakeFile({Counting("k", rows, [](size_t i) { return i == at || i == rows - 1; }), Column("s", rows, [](size_t) { return "ab"; }),
                              Counting("c", rows, [](size_t i) { return i == at ? 1'000'000 : 1; }), std::move(z)}, {.text_sizes = true});
  const auto [got, filter] = Engine(1).Filtered("SELECT octet_length(z) AS z, length(repeat(s, c)) AS n FROM t WHERE k = 1", {file}, 48 * M);
  CHECK((got == Lines{"100000|2000000", "1|2"}) && filter.rows_in == rows && filter.batches_in < 100);
}
// Contexts that read ahead go by the size of the rows that are left, not of all that they read.
void FewLongRowsThatWaitForTheirTurn(size_t threads) {
  constexpr size_t rows = 20 * 8192;
  const auto text = [](size_t i) { return i % 16 ? "" : std::string(960, 'x'); };
  Engine(threads).Check({Make(text, rows, {.group_rows = 8192, .text_sizes = true}, Coding::Plain)}, "s", "WHERE i % 16 = 0",
                        [&](size_t i) { return i % 16 ? std::nullopt : std::optional(text(i)); }, 16 * M, rows);
}
// Such a scan has no estimate. The filter drops the first rows, and all rows of a later group.
void AFilterWithoutTexts() {
  constexpr size_t rows = 3 * kGroup;
  Lines want;
  for (size_t i = 11; i < rows; ++i)
    if (i % 5 == 1 && (i < kGroup || i + i % 1000 > rows)) want.push_back(std::to_string(i));
  const auto file = MakeFile({Counting("i", rows), Counting("c", rows, [](size_t i) { return static_cast<int64_t>(i % 1000); })}, kLayout);
  CHECK(Engine(1).Stream("SELECT i FROM t WHERE i % 5 = 1 AND i > 10 AND (i < 4096 OR i + c > 12288)", {file}).rows == want);
}
// A top-k reads the keys first. Here only the first key of a row group can win, and a page of keys spans four pages of texts.
void PagesOfTextsThatNoKeyNeeds() {
  constexpr size_t rows = 5 * kGroup;
  auto texts = Column("s", rows, [](size_t) { return Repeat("ab", kLetters / 2); }, Coding::Plain);
  texts.page_rows = 8;
  const auto file = MakeFile({Counting("k", rows, [](size_t i) { return static_cast<int64_t>(i % kGroup || i < kGroup ? 100 + i % kGroup : i / kGroup); }), std::move(texts)},
                             {.group_rows = kGroup, .page_rows = 32, .text_sizes = true});
  Lines want;
  for (const int key : {1, 2, 3, 4, 100}) want.push_back(std::to_string(key) + "|" + Repeat("ab", kLetters / 2));
  for (const uint64_t limit : {16 * M, 24 * M, 1024 * M})
    for (const std::string condition : {"s LIKE '%a%'", "length(s) > 5"})
      CHECK(Engine(1).Stream("SELECT k, s FROM t WHERE " + condition + " ORDER BY k LIMIT 5", {file}, limit).rows == want);
}

// A step that takes few rows looks at the lengths of few texts, and not at those of all rows that are left in the page. Otherwise a
// query with little memory spends most of its time on that. To find its rows, a step looks at 1, 2, 4 and so on of them, up to the
// first number that is too large.
void SmallStepsLookAtFewTexts(Coding coding) {
  constexpr size_t rows = 65536;
  const auto text = [](size_t i) { return Letters(i, 20 + i * 7919 % 160); };
  const auto file = Make(text, rows, {.page_rows = 8192, .text_sizes = true}, coding);
  std::atomic<uint64_t> looks{0};
  quixote::detail::parquet_scan::TextLengthsRead() = &looks;
  const auto got = Engine(8).Stream("SELECT i, s FROM t", {file}, 6 * M);
  quixote::detail::parquet_scan::TextLengthsRead() = nullptr;
  CHECK(got.rows.size() == rows && got.batches.size() > 50);
  for (size_t i = 0; i < rows; ++i) CHECK(got.rows[i] == std::to_string(i) + "|" + text(i));
  CHECK(looks >= rows && looks < 5 * rows);
}

// --- Everything else. ---

void OtherBatchesStayWhole() {
  constexpr size_t batch = 32768, rows = 4 * batch;
  const Engine engine(1);
  const auto words = Make(Word, rows, {.text_sizes = true});
  for (const std::string sql : {"SELECT i, s FROM t", "SELECT i, concat(s, 'x') AS x FROM t", "SELECT i, s FROM t WHERE i >= 0"})
    CHECK(engine.Stream(sql, {words}, 1024 * M).batches == std::vector<uint64_t>(4, batch));
  // After long texts, the batches of short ones get their size back. The last batch is what is left.
  const auto text = [](size_t i) { return i < kGroup ? Letters(i) : Word(i); };
  const auto got = engine.Stream("SELECT i, concat(s, 'x') AS x FROM t", {Make(text, rows, {.text_sizes = true})}, 32 * M);
  CHECK(got.rows.size() == rows && std::ranges::max(got.batches) > 10'000 && got.batches.size() < 100);
  for (size_t i = 0; i < rows; ++i) CHECK(got.rows[i] == std::to_string(i) + "|" + text(i) + "x");
}
}  // namespace

int main() {
  for (const size_t threads : {1, 8}) {
    RUN(BeforeOtherStages(threads));
    RUN(AFooterWithoutTheSizeOfTheTexts(threads));
    RUN(PagesOfPlainTexts(threads));
    RUN(TextsThatGetLonger(threads));
    RUN(AFilterOnASecondText(threads));
    RUN(ARowThatIsTooLargeForAShare(threads));
    RUN(AConditionThatMakesLongTextsOfTheEntries(threads));
    RUN(PagesWithoutANeededRow(threads));
    RUN(FewLongRowsThatWaitForTheirTurn(threads));
  }
  for (const size_t threads : {1, 16}) RUN(DroppedRowsAreNotTakenOneByOne(threads));
  RUN(APaddingCountsAfterManyResults());
  RUN(AbsurdCountsThatCancelOut());
  RUN(ALongEntryThatNoRowOfTheResultHas());
  RUN(OneLongEntryOfWhichOnlyTheLengthIsRead());
  RUN(LongEntriesAfterACheapDictionary());
  RUN(OnlyTheLengthOfATextThatIsSearched());
  RUN(RowsThatThePageIndexExcludes());
  RUN(RowsThatAFilterHasDropped());
  RUN(AFilterWithoutTexts());
  RUN(PagesOfTextsThatNoKeyNeeds());
  for (const auto coding : {Coding::Dictionary, Coding::Plain, Coding::DeltaLength, Coding::DeltaBytes}) RUN(SmallStepsLookAtFewTexts(coding));
  RUN(OtherBatchesStayWhole());
}
