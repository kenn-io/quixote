// SPDX-License-Identifier: MIT
#include "run.h"

#include <algorithm>
#include <memory>
#include <utility>

#include "cells.h"
#include "quixote/error.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

namespace sqltest {
namespace {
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

// The same on every machine, so not the defaults for a host, which has more threads or fewer.
std::shared_ptr<quixote::Runtime> MakeRuntime(const Settings& settings) {
  const quixote::RuntimeOptions options{.cpu_threads = settings.threads, .memory_limit = uint64_t{1} << 30};
  return settings.stress ? MakeTestRuntime(options) : quixote::Runtime::Make(options);
}

struct Answer {
  std::vector<Row> rows{};  // Nothing for a statement without rows.
  int64_t rows_affected = -1;
  std::string error_kind{}, error{};
};

Answer Execute(quixote::Session& session, const std::string& sql) {
  Answer answer;
  try {
    const auto result = session.Execute(sql);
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
    return answer.rows.size() > 2 && !record.rowsort && !record.nosort && !OrdersRows(record.sql) ? kNoOrder : "the answer is missing. If this one is right, --complete adds it";
  if (record.expected[0] != answer.rows[0]) {
    record.expected = Columns(record.expected), answer.rows = Columns(answer.rows);
    return "the names or types of the columns differ";
  }
  return record.expected == answer.rows ? "" : "the rows differ";
}
}  // namespace

Result RunLines(const Lines& lines, std::size_t only, const Settings& settings, const std::function<void(std::size_t)>& at) {
  Result result;
  auto records = Parse(lines);
  if (only) {
    const auto chosen = [&](const Record& record) { return record.first <= only && only <= record.end; };
    const auto last = std::find_if(records.rbegin(), records.rend(), chosen).base();
    if (last == records.begin()) throw FormatError(only, "no test is on this line");
    records.erase(last, records.end());
    std::erase_if(records, [&](const Record& record) { return record.query && !chosen(record); });
  }
  const auto runtime = MakeRuntime(settings);
  auto session = std::make_unique<quixote::Session>(runtime);
  for (std::size_t i = 0; i < records.size(); ++i) {
    auto& record = records[i];
    at(record.line);
    auto answer = Execute(*session, record.sql);
    ++(record.query ? result.queries : result.statements);
    auto message = record.query ? Check(record, answer) : Check(std::as_const(record), answer);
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
    result.failures.push_back({.line = lines.size(), .message = "memory is still in use after the last test"});
  return result;
}
}  // namespace sqltest
