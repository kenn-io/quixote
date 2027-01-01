// SPDX-License-Identifier: MIT
// Data sets of several files. Each file has its own layout, statistics and compression, and what is wrong with one is found when the
// scan is made. Files that are not in memory are opened a few ahead. Nobody may notice that but by the time it takes: the error is
// always that of the first bad file, and one free file handle is enough.
#include <cstring>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

#include "batch.h"
#include "parquet_field_ids.h"
#include "parquet_pages.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#if !defined(_WIN32)
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace quixote;
using namespace quixote::test;
namespace fs = std::filesystem;

namespace {
constexpr size_t kFiles = 30;

// Two rows, a and a + 100, with a text of `length` bytes that the footer has as well.
Bytes File(int64_t a, size_t length = 1) {
  auto numbers = Integers("a", {a, a + 100});
  auto texts = Texts("s", {std::string(length, 'x'), std::string(length, 'x')}, Coding::Plain);
  numbers.statistics = texts.statistics = true;
  return *MakeFile({std::move(numbers), std::move(texts)}, {});
}

struct Files : Directory {
  explicit Files(const std::vector<size_t>& lengths = {1}) {
    for (size_t f = 0; f < kFiles; ++f) {
      paths.push_back((dir / ("part" + std::to_string(f) + ".parquet")).string());
      bytes.push_back(File(static_cast<int64_t>(f), lengths[f % lengths.size()]));
      Restore(f);
    }
  }
  void Restore(size_t f) const {
    fs::remove(paths[f]);
    Save(paths[f], bytes[f]);
  }
  std::vector<std::string> paths;
  std::vector<Bytes> bytes;
};

// The files were just written, so they are in memory. Linux can drop one once it is on the disk, but not in a file system that has no
// disk. From the first file on that is not in memory, the next ones are opened ahead. macOS always does that.
void Forget(const std::vector<std::string>& paths) {
#if defined(__linux__)
  for (const auto& path : paths) {
    if (!fs::is_regular_file(path)) continue;
    const int file = ::open(path.c_str(), O_RDWR);
    CHECK(file >= 0 && ::fsync(file) == 0);
    ::posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED);
    ::close(file);
    return;
  }
#endif
}

// --- What is wrong with a file. ---

using Damage = std::function<void(const std::string& path, const Bytes& bytes)>;
void Remove(const std::string& path, const Bytes&) { fs::remove(path); }
void Cut(const std::string& path, const Bytes& bytes) { Save(path, std::span(bytes).first(bytes.size() - 20)); }
void Shorten(const std::string& path, const Bytes& bytes) { Save(path, std::span(bytes).first(4)); }
void NearlyEmpty(const std::string& path, const Bytes& bytes) { Save(path, std::span(bytes).first(10)); }
void ZeroTheFooter(const std::string& path, const Bytes& bytes) {
  auto damaged = bytes;
  uint32_t length;
  std::memcpy(&length, damaged.data() + damaged.size() - 8, 4);
  std::memset(damaged.data() + damaged.size() - 8 - length, 0, length);
  Save(path, damaged);
}
void OtherType(const std::string& path, const Bytes&) { Save(path, *MakeFile({Texts("a", {"text"}, Coding::Plain), Texts("s", {"x"}, Coding::Plain)}, {})); }
#if !defined(_WIN32)
// Without a writer, opening it would wait forever.
void Pipe(const std::string& path, const Bytes&) {
  fs::remove(path);
  CHECK(::mkfifo(path.c_str(), 0600) == 0);
}
#endif

// The code and the text of the error.
std::string ErrorOf(const Session& session, const Files& files) {
  Forget(files.paths);
  try { ScanParquet(session, files.paths); }
  catch (const EngineError& error) { return std::to_string(static_cast<int>(error.code())) + " " + error.what(); }
  throw std::runtime_error("expected an error");
}
bool Has(const std::string& text, const std::string& part) { return text.find(part) != text.npos; }

void TheFirstBadFileIsReported() {
  const Files files;
  const Session session(MakeTestRuntime());
  const std::pair<Damage, std::string> firsts[] = {{Remove, ""}, {Cut, "invalid Parquet magic"}, {Shorten, "Parquet file is too short"}, {NearlyEmpty, "Parquet file is too short"}};
  std::vector<Damage> seconds{Remove, Cut, Shorten, ZeroTheFooter};
#if !defined(_WIN32)
  seconds.push_back(Pipe);
#endif
  for (const size_t place : {0, 12})
    for (const auto& [first, text] : firsts) {
      first(files.paths[place], files.bytes[place]);
      const auto alone = ErrorOf(session, files);
      CHECK(Has(alone, text) && Has(alone, fs::path(files.paths[place]).filename().string()));
      for (const auto& second : seconds) {
        for (const size_t behind : {place + 1, place + 3, kFiles - 1}) {
          second(files.paths[behind], files.bytes[behind]);
          CHECK(ErrorOf(session, files) == alone);
        }
        for (const size_t behind : {place + 1, place + 3, kFiles - 1}) files.Restore(behind);
      }
      files.Restore(place);
    }
  CHECK(ScanParquet(session, files.paths).Collect().num_rows() == 2 * kFiles);
}

// All footers are read before the first one is decoded.
void AFileThatCannotBeReadComesBeforeOneThatDoesNotFit() {
  const Files files;
  const Session session(MakeTestRuntime());
  Remove(files.paths[20], {});
  const auto missing = ErrorOf(session, files);
  for (const auto& bad : {ZeroTheFooter, OtherType}) {
    bad(files.paths[3], files.bytes[3]);
    CHECK(ErrorOf(session, files) == missing);
  }
  files.Restore(20);
  const auto differs = ErrorOf(session, files);
  CHECK(Has(differs, "cannot read the column 'a' of these Parquet files together") && Has(differs, fs::path(files.paths[0]).filename().string()) &&
        Has(differs, fs::path(files.paths[3]).filename().string()));
}

void FootersOfVeryDifferentLength() {
  const std::vector<size_t> lengths{1, 40, 3000, 200'000, 7};
  const Files files(lengths);
  Session session(MakeTestRuntime());
  Forget(files.paths);
  session.RegisterQuery("t", ScanParquet(session, files.paths));
  size_t texts = 0, numbers = 0;
  for (size_t f = 0; f < kFiles; ++f) texts += 2 * lengths[f % lengths.size()], numbers += 2 * f + 100;
  CHECK(Rows(session.Sql("SELECT count(*) AS n, CAST(sum(a) AS BIGINT) AS a, CAST(sum(length(s)) AS BIGINT) AS s FROM t").Collect()) ==
        std::vector<std::string>{std::to_string(2 * kFiles) + "|" + std::to_string(numbers) + "|" + std::to_string(texts)});
}

#if !defined(_WIN32)
void AFewFreeFileHandlesAreEnough(size_t free) {
  const Files files;
  const Session session(MakeTestRuntime({.cpu_threads = 2}));
  Forget(files.paths);
  rlimit before;
  CHECK(::getrlimit(RLIMIT_NOFILE, &before) == 0);
  auto low = before;
  low.rlim_cur = 100;
  std::vector<int> held;
  const auto let_go = [&](size_t keep) {
    for (; held.size() > keep; held.pop_back()) ::close(held.back());
  };
  CHECK(::setrlimit(RLIMIT_NOFILE, &low) == 0);
  for (int handle; (handle = ::open("/dev/null", O_RDONLY)) >= 0;) held.push_back(handle);
  const auto most = held.size();
  let_go(most - free);
  fs::rename(files.paths[20], files.paths[20] + "x");
  std::string error;
  try { ScanParquet(session, files.paths); } catch (const EngineError& missing) { error = missing.what(); }
  fs::rename(files.paths[20] + "x", files.paths[20]);
  std::optional<Query> scan;
  try { scan = ScanParquet(session, files.paths); } catch (const EngineError& failed) { std::fprintf(stderr, "%s\n", failed.what()); }
  let_go(0);
  CHECK(::setrlimit(RLIMIT_NOFILE, &before) == 0);
  CHECK(most > 50 && Has(error, "No such file or directory") && scan);
  CHECK(scan->Collect().num_rows() == 2 * kFiles);
}
#endif

// --- What each file has of its own. ---

using Shared = std::shared_ptr<const Bytes>;
Query Scan(const Session& session, const std::vector<Shared>& files, std::optional<std::vector<std::string>> columns = {}) {
  std::vector<ParquetFile> inputs;
  for (const auto& file : files) inputs.push_back(InMemory(file, "file " + std::to_string(inputs.size())));
  return ScanParquet(session, std::move(inputs), std::move(columns));
}
// A key and a text of `count` rows from `first` on.
std::vector<PageColumn> Keyed(int64_t first, size_t count, Coding coding = Coding::Plain) {
  std::vector<int64_t> keys(count);
  std::vector<std::optional<std::string>> texts;
  for (size_t i = 0; i < count; ++i) keys[i] = first + static_cast<int64_t>(i), texts.push_back("text " + std::to_string(keys[i]));
  std::vector columns{Integers("key", keys), Texts("label", std::move(texts), coding)};
  for (auto& column : columns) column.statistics = true;
  return columns;
}

// Only the second page of one row group in one file can have the key. A page before it is damaged, and nobody reads that.
void StatisticsAndPagesOfEachFile() {
  for (const auto coding : {Coding::Plain, Coding::Dictionary}) {
    std::vector<Shared> files;
    std::vector<PagePlace> places;
    for (const auto codec : {Codec::SNAPPY, Codec::ZSTD, Codec::LZ4_RAW}) {
      std::vector<PagePlace> here;
      files.push_back(MakeFile(Keyed(static_cast<int64_t>(8 * files.size()), 8, coding), {.group_rows = 4, .page_rows = 2, .codec = codec, .index = true}, &here));
      if (files.size() == 2) places = here;
    }
    auto damaged = *files[1];
    for (const auto& place : places)
      if (place.group == 1 && place.column == 1 && place.first_row == 4) std::memset(damaged.data() + place.offset, 0, 8);
    CHECK(damaged != *files[1]);
    files[1] = std::make_shared<Bytes>(std::move(damaged));
    const auto runtime = MakeTestRuntime({.cpu_threads = 4, .io_threads = 2});
    const Session session(runtime);
    const auto scan = Scan(session, files, std::vector<std::string>{"label", "key"});
    Fails(ErrorCode::Invalid, [&] { scan.Collect(); });
    const auto found = scan.Filter(Col("key").Equal(Lit(int64_t{14}))).Collect({.profile = true});
    CHECK(Rows(found) == std::vector<std::string>{"text 14|14"});
    const auto profile = found.profile();
    const auto op = std::ranges::find(profile->operators, "ParquetScan", &OperatorProfile::name);
    CHECK(op != profile->operators.end() && op->row_groups_pruned == 5 && op->pages_pruned >= 1);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
}

// The footers of later files are checked as well, also for columns that nobody asks for.
void LaterFootersThatAreWrong() {
  const Session session(MakeTestRuntime());
  const auto good = MakeFile(Keyed(0, 2));
  const auto refuses = [&](const Shared& bad, const std::vector<std::string>& columns, const std::string& message) {
    CHECK(Scan(session, {good}, columns).Collect().num_rows() == 2);
    CHECK(Has(Fails(ErrorCode::Invalid, [&] { Scan(session, {good, bad}, columns); }), message));
  };
  refuses(WithFooter(*good, [](format::FileMetaData& footer) { footer.row_groups[0].columns[1].meta_data.__set_path_in_schema({"other"}); }), {"key"}, "disagrees with schema");
  // The end of the footer in the middle of a name, and a second number of rows behind it.
  uint32_t length;
  std::memcpy(&length, good->data() + good->size() - 8, 4);
  for (const bool cut : {true, false}) {
    const auto body = good->size() - 8;
    Bytes bad(good->begin(), good->begin() + static_cast<std::ptrdiff_t>(body));
    if (cut) bad.resize(body - 20);
    else for (int i = 0; i < 3; ++i) bad.insert(bad.end() - 1, std::byte{6});
    const auto now = static_cast<uint32_t>(length + bad.size() - body);
    bad.resize(bad.size() + 8);
    std::memcpy(bad.data() + bad.size() - 8, &now, 4);
    std::memcpy(bad.data() + bad.size() - 4, "PAR1", 4);
    refuses(std::make_shared<Bytes>(std::move(bad)), {}, "");
  }
}

// What a writer notes about Arrow types can differ. The result has one type for both, which holds the values of each file.
void AnotherWidthOfOffsets() {
  const Session session(MakeTestRuntime());
  const auto file = [](Type type, int64_t key) { return MakeFile(Keyed(key, 1), {.arrow = Schema{{{"key", Type::Int64, false, {}}, {"label", std::move(type), false, {}}}}}); };
  const auto small = file(Type::Utf8, 1), large = file(Type::LargeUtf8(), 2);
  using Lines = std::vector<std::string>;
  for (const auto& [files, rows] : {std::pair{std::vector{small, large}, Lines{"1|text 1", "2|text 2"}}, {{large, small}, {"2|text 2", "1|text 1"}}, {{small, small, large}, {"1|text 1", "1|text 1", "2|text 2"}}}) {
    const auto scan = Scan(session, files);
    CHECK(scan.schema().fields[1].type == Type::LargeUtf8() && Rows(scan.Collect()) == rows);
    CHECK(Rows(scan.Filter(Col("label").Equal(LitUtf8("text 2"))).Collect()) == Lines{"2|text 2"});
  }
  CHECK(Scan(session, {small, small}).schema().fields[1].type == Type::Utf8);
}

// Both names of a map change together if one of them differs. One alone could become the same as the other.
void NamesOfAMapStayDifferent() {
  const auto map = [](std::string key, std::string item) { return Type::Map({std::move(key), Type::Utf8, false, {}}, {std::move(item), Type::Int64, true, {}}); };
  const auto usual = map("key", "value");
  for (const auto& [one, other] : {std::pair{map("left", "key"), map("right", "key")}, {map("value", "a"), map("value", "b")}, {map("a", "b"), map("b", "a")}, {map("keys", "values"), usual}})
    CHECK(detail::TypeForBoth(one, other) == usual && detail::TypeForBoth(other, one) == usual);
  CHECK(detail::TypeForBoth(map("left", "key"), map("left", "key")) == map("left", "key"));
}

// Two files without rows, one of them with an empty row group, and two with a row in each group.
void AQueryRunsAgainAfterACancelAndALowLimit() {
  const auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 2});
  Session session(runtime);
  const auto rows = MakeFile(Keyed(1, 4), {.group_rows = 1, .codec = Codec::ZSTD});
  const auto empty = MakeFile(Keyed(1, 0)), no_rows_in_group = WithFooter(*MakeFile(Keyed(1, 1)), [](format::FileMetaData& footer) {
    footer.__set_num_rows(0);
    footer.row_groups[0].__set_num_rows(0);
    for (auto& column : footer.row_groups[0].columns) column.meta_data.__set_num_values(0);
  });
  const auto scan = Scan(session, {empty, no_rows_in_group, rows, rows});
  Fails(ErrorCode::ResourceLimit, [&] { scan.Collect({.memory_limit = 1 << 10}); });
  {
    auto stream = scan.Stream({.max_contexts = 1});
    CHECK(Rows(Table::FromBatches(stream.schema(), {*stream.Next()})) == std::vector<std::string>{"1|text 1"});
    session.Cancel();
    Fails(ErrorCode::Cancelled, [&] { while (stream.Next()) {} });
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(Rows(scan.Collect({.memory_limit = 2 << 20, .max_contexts = 2})) == (std::vector<std::string>{"1|text 1", "2|text 2", "3|text 3", "4|text 4", "1|text 1", "2|text 2", "3|text 3", "4|text 4"}));
}
}  // namespace

int main() {
  RUN(StatisticsAndPagesOfEachFile());
  RUN(LaterFootersThatAreWrong());
  RUN(AnotherWidthOfOffsets());
  RUN(NamesOfAMapStayDifferent());
  RUN(AQueryRunsAgainAfterACancelAndALowLimit());
  RUN(TheFirstBadFileIsReported());
  RUN(AFileThatCannotBeReadComesBeforeOneThatDoesNotFit());
  RUN(FootersOfVeryDifferentLength());
#if !defined(_WIN32)
  RUN(AFewFreeFileHandlesAreEnough(1));
  RUN(AFewFreeFileHandlesAreEnough(3));
#endif
}
