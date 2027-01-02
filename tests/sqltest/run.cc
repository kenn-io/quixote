// SPDX-License-Identifier: MIT
#include "run.h"

#include <algorithm>
#include <filesystem>
#include <memory>
#include <optional>
#include <random>
#include <system_error>
#include <utility>

#include "cells.h"
#include "distinct_group.h"
#include "list_apply.h"
#include "runtime.h"
#include "quixote/error.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sort.h"
#include "sql/cardinality.h"
#include "stands_at_wakes.h"
#if defined(QUIXOTE_SQLTEST_PARQUET)
#include "quixote/parquet.h"
#endif

namespace sqltest {
namespace {
namespace fs = std::filesystem;

const char* KindName(quixote::ErrorCode code) {
  switch (code) {
    case quixote::ErrorCode::Invalid: return "Invalid";
    case quixote::ErrorCode::Type: return "Type";
    case quixote::ErrorCode::ResourceLimit: return "ResourceLimit";
    case quixote::ErrorCode::Cancelled: return "Cancelled";
    case quixote::ErrorCode::IO: return "IO";
    case quixote::ErrorCode::NotImplemented: return "NotImplemented";
    case quixote::ErrorCode::Internal: return "Internal";
  }
  return "unknown";
}

// A new directory, which lasts as long as this. One is for what a run writes to disk, and one for the files of its statements.
class Directory {
 public:
  Directory() : path_(fs::canonical(fs::temp_directory_path()) / ("quixote sqltest " + std::to_string(std::random_device{}()))) {
    fs::create_directory(path_);
  }
  ~Directory() {
    std::error_code ignored;
    fs::remove_all(path_, ignored);
  }
  Directory(const Directory&) = delete;
  Directory& operator=(const Directory&) = delete;
  const fs::path& path() const { return path_; }

 private:
  fs::path path_;
};

// For a query. With so much for each thread, the engine computes windows on all of them.
constexpr uint64_t kUsual = 128 << 20, kMuch = uint64_t{1} << 30;

// The same on every machine, so not the defaults for a host, which has more threads or fewer.
std::pair<std::shared_ptr<quixote::Runtime>, ChosenOrder*> MakeRuntime(const Settings& settings, const std::optional<Directory>& spill) {
  quixote::RuntimeOptions options{.cpu_threads = settings.threads, .memory_limit = uint64_t{1} << 30};
  if (spill) options.spill_directory = spill->path(), options.max_spill_bytes = uint64_t{1} << 30;
  if (!settings.stress) return {quixote::Runtime::Make(options), nullptr};
  options.memory_limit = 4 * kMuch;
  // What the engine does only for many rows or with much memory. A window gets its rows in batches of `output`, and each
  // thread takes a few of them.
  quixote::detail::sort_step_rows.output = 50;  // Fewer find no more, and take far longer.
  quixote::detail::sort_step_rows.free = 1 << 10;  // A sort can stay in memory with little of it, and has to go to disk late.
  quixote::detail::HeapsBytes() = 1;
  quixote::detail::DistinctState::SmallSetRows() = 3;
  quixote::detail::DistinctState::OwnTextBytes() = 1 << 10;
  quixote::sql::RowsWorthALook() = 1;
  quixote::detail::ElementsAtOnce() = 3;
  if (!settings.order) return {MakeTestRuntime(options), nullptr};
  auto made = ChosenOrder::Make(options);
  made.second->StandAtWakes(3);
  made.second->RunByItself(*made.first);
  return made;
}

std::unique_ptr<quixote::Session> MakeSession(std::shared_ptr<quixote::Runtime> runtime, uint64_t query_memory) {
  auto session = std::make_unique<quixote::Session>(std::move(runtime), query_memory);
#if defined(QUIXOTE_SQLTEST_PARQUET)
  quixote::EnableParquetSql(*session);
#endif
  return session;
}

// Whether a record only reads: a query, or one that has to fail.
bool Reads(const Record& record) {
  if (record.query || record.program) return true;
  std::string word;
  for (const char c : record.sql.substr(0, 8))
    if (c != '(' && c != ' ' && c != '\n') word += static_cast<char>(c | 0x20);
  return !record.error_kind.empty() && (word.starts_with("select") || word.starts_with("with"));
}

struct Answer {
  std::vector<Row> rows{};  // Nothing for a statement without rows.
  int64_t rows_affected = -1;
  std::string error_kind{}, error{};
};

// Makes the folder for the first statement that names it. The name stands in a text, where an apostrophe is written twice.
Answer Execute(quixote::Session& session, const Record& record, std::optional<Directory>& folder, std::size_t memory) {
  Answer answer;
  std::string sql = record.sql;
  for (std::size_t at = 0; (at = sql.find(kRunFolder, at)) != sql.npos;) {
    if (!folder) folder.emplace();
    std::string path;
    for (const char c : folder->path().generic_string()) path += c == '\'' ? "''" : std::string(1, c);
    sql.replace(at, kRunFolder.size(), path);
    at += path.size();
  }
  try {
    quixote::ExecutionOptions options;
    if (memory) options.memory_limit = uint64_t{memory} << 10;
    if (record.program) {
      const auto table = session.Sancho(sql, {}, {}, record.files ? *record.files : std::map<std::string, std::string>()).Collect(options);
      answer.rows = TableRows(table);
      const auto& fields = table.schema().fields;
      for (std::size_t i = 0; i < fields.size(); ++i)
        if (fields[i].nullable) answer.rows[0][i] += '?';
      return answer;
    }
    const auto result = session.Execute(sql, {}, options);
    answer.rows_affected = result.rows_affected;
    if (result.table) answer.rows = TableRows(*result.table);
  } catch (const quixote::EngineError& error) {
    answer.error_kind = KindName(error.code());
    answer.error = error.what();
  }
  return answer;
}

// What is wrong with a statement, or nothing.
std::string Check(const Record& record, const Answer& answer) {
  if (!record.error_kind.empty()) {
    if (answer.error_kind.empty()) return "this has to fail, and it did not";
    if (answer.error_kind != record.error_kind) return "expected an error of the kind " + record.error_kind + ", got " + answer.error_kind;
    if (record.error_text.empty()) return "no part of the error message is below ----";
    if (answer.error.find(record.error_text) == answer.error.npos) return "the error message does not contain: " + record.error_text;
    return "";
  }
  if (!answer.error_kind.empty()) return "this failed";
  if (!answer.rows.empty()) return "this has rows, which `statement` does not check. Use `query`";
  if (record.count && *record.count != answer.rows_affected)
    return "expected " + std::to_string(*record.count) + " changed rows, got " + std::to_string(answer.rows_affected);
  return "";
}

// Each column in a row of its own, so that the picture of the difference has one line for each wrong one.
std::vector<Row> Columns(const std::vector<Row>& rows) {
  std::vector<Row> out;
  for (const auto& column : rows[0]) out.push_back({column});
  return out;
}

std::string Check(Record& record, Answer& answer) {
  if (!answer.error_kind.empty()) return "this failed";
  if (answer.rows.empty()) return "this has no rows. Use `statement` for it";
  if (record.rowsort)
    for (auto* rows : {&record.expected, &answer.rows})
      if (!rows->empty()) std::sort(rows->begin() + 1, rows->end());
  if (record.expected.empty())
    return answer.rows.size() > 2 && !record.program && !record.rowsort && !record.nosort && !OrdersRows(record.sql) ? kNoOrder : "the answer is missing. If this one is right, --complete adds it";
  if (record.expected[0] != answer.rows[0]) {
    record.expected = Columns(record.expected), answer.rows = Columns(answer.rows);
    return "the names or types of the columns differ";
  }
  return record.expected == answer.rows ? "" : record.same ? "the rows differ from those of a plain run" : "the rows differ";
}
}  // namespace

std::vector<Record> Choose(const Lines& lines, std::size_t only) {
  auto records = Parse(lines);
  if (only) {
    const auto chosen = [&](const Record& record) { return record.first <= only && only <= record.end; };
    const auto last = std::find_if(records.rbegin(), records.rend(), chosen).base();
    if (last == records.begin()) throw FormatError(only, "no test is on this line");
    records.erase(last, records.end());
    std::erase_if(records, [&](const Record& record) { return record.query && !chosen(record); });
  }
  return records;
}

std::vector<Failure> AnswerPlainly(std::vector<Record>& records, const At& at) {
  std::vector<Failure> failures;
  if (std::ranges::none_of(records, &Record::same)) return failures;
  // One thread takes all rows, also after another file has set the small limits of --stress, which are those of the process.
  std::optional<Directory> folder;
  const auto session = MakeSession(quixote::Runtime::Make({.cpu_threads = 1, .memory_limit = uint64_t{1} << 30}), kUsual);
  for (auto& record : records) {
    if (record.query && !record.same) continue;
    at(record.line);
    auto answer = Execute(*session, record, folder, 0);
    if (!record.same) continue;  // If a statement goes wrong, the next run says so.
    if (answer.rows.empty())
      failures.push_back({.line = record.line, .message = answer.error_kind.empty() ? "this has no rows. Use `statement` for it" : "this failed in a plain run",
                          .sql = record.sql, .loop = record.loop, .engine_says = answer.error_kind.empty() ? "" : answer.error_kind + ": " + answer.error});
    record.expected = std::move(answer.rows);
  }
  return failures;
}

bool ContextsCanStand() { return StandsAtWakes::kCanStand; }

Result RunTests(std::vector<Record> records, std::size_t end, const Settings& settings, const At& at) {
  Result result;
  std::optional<Directory> spill, folder;
  if (settings.stress || settings.memory) spill.emplace();
  const auto [runtime, order] = MakeRuntime(settings, spill);
  quixote::detail::RuntimeAccess::BeginSmallWith(*runtime, uint64_t{settings.small_start} << 10);
  auto session = MakeSession(runtime, settings.stress ? kMuch : kUsual);
  for (std::size_t i = 0; i < records.size(); ++i) {
    auto& record = records[i];
    at(record.line);
    if (order) order->Rest(), order->Seed(settings.order * 1000003 + record.line);  // So the test alone does the same.
    const auto written = runtime->stats().total_spilled_bytes;
    const std::size_t memory = Reads(record) ? settings.memory : 0;
    auto answer = Execute(*session, record, folder, memory);
    ++(record.query ? result.queries : result.statements);
    result.spilled += runtime->stats().total_spilled_bytes > written;
    const bool limited = memory && answer.error_kind == "ResourceLimit";
    // How much several threads need at once depends on which of them is faster.
    const bool answers = record.limit && memory >= record.limit && settings.threads == 1;
    if (limited && !answers) {
      ++result.limited;
      continue;
    }
    auto message = limited ? "this has to answer with " + std::to_string(record.limit) + " KiB, and it needed more memory. If the change is meant to need more, raise the number"
                           : record.query ? Check(record, answer) : Check(std::as_const(record), answer);
    if (message.empty()) continue;
    // What follows can need the tables as they should be now. A query that did not fail as it should has changed nothing.
    const bool ends = !record.query && (record.error_kind.empty() || (answer.error_kind.empty() && answer.rows.empty()));
    if (const auto rest = records.size() - i - 1; ends && rest)
      message += ". " + std::to_string(rest) + (rest == 1 ? " test" : " tests") + " after it did not run";
    result.failures.push_back({.line = record.line, .message = std::move(message), .sql = record.sql, .loop = record.loop,
                               .engine_says = answer.error_kind.empty() ? "" : answer.error_kind + ": " + answer.error,
                               .expected = record.expected, .actual = answer.rows});
    if (ends) break;
    if (record.query && record.expected.empty() && !answer.rows.empty() && result.failures.back().message != kNoOrder) {
      record.expected = std::move(answer.rows);
      result.unanswered.push_back(std::move(record));
    }
  }
  session.reset();
  if (const auto stats = runtime->stats(); stats.working_live_bytes || stats.active_reserved_bytes || stats.held_bytes)
    result.failures.push_back({.line = end, .message = "memory is still in use after the last test"});
  if (spill && (runtime->stats().spilled_bytes || !fs::is_empty(spill->path())))
    result.failures.push_back({.line = end, .message = "there are still files on disk after the last test"});
  return result;
}
}  // namespace sqltest
