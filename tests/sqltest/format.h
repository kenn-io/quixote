// SPDX-License-Identifier: MIT
// What a file in tests/sql or tests/sancho says. tests/sql/README.md explains the words.
#pragma once
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace sqltest {
using Lines = std::vector<std::string>;
using Row = std::vector<std::string>;  // One text for each column.

// A mistake in a file, with its line.
struct FormatError : std::runtime_error {
  FormatError(std::size_t line, const std::string& message) : runtime_error(message), line(line) {}
  std::size_t line;
};

// One statement, query or program. A loop has become one record for each of its values.
struct Record {
  bool query = false;    // Its rows are compared. Also for a program that has to work.
  bool program = false;  // `sql` is a program in Sancho.
  std::shared_ptr<const std::map<std::string, std::string>> files{};  // Of a program: the texts of the files above it that it can use.
  std::size_t first = 0, line = 0, end = 0;  // Counted from 1: where its comment begins, its first word, and its last line.
  std::string sql{};
  std::string loop{};  // Such as "x = 3, y = a".

  // A statement has to fail like this, or to change so many rows.
  std::string error_kind{}, error_text{};
  std::optional<int64_t> count{};

  // A query. `answer` is the number of lines before the first one of the answer. The first row has the names and types.
  bool rowsort = false, nosort = false;
  bool same = false;  // Without an answer in the file: that of a plain run is the right one.
  std::size_t limit = 0;  // In KiB. One thread has to answer it with so much memory. 0 if the file does not say so.
  std::size_t answer = 0;
  std::vector<Row> expected{};

  std::string duckdb_differs{};  // The comment that says why, or nothing.
};

Lines ReadLines(const std::filesystem::path& path);
// Refuses all that would leave something unchecked.
std::vector<Record> Parse(const Lines& lines);

// A line has two spaces or more, or a tab, between two values.
Row SplitRow(std::string_view line);
// Lines that SplitRow reads, with the columns below each other.
Lines AlignRows(const std::vector<Row>& rows);
// Text as it is, or in quotes where SplitRow or a reader could take it for something else.
std::string Quote(std::string_view text, bool always = false);
std::size_t Width(std::string_view text);  // In characters.
std::size_t Number(std::string_view text);  // 0 if this is not a whole number.

// In a statement, an empty folder that each run of a file has for itself, and that is gone afterwards.
inline constexpr std::string_view kRunFolder = "${folder}";

inline constexpr const char* kNoOrder =
    "the query has several rows and no ORDER BY. Write `query rowsort` if they can come in any order, or `query nosort` if this order is promised";

// Whether ORDER BY applies to all of a query. One in parentheses, such as that of a window, does not.
bool OrdersRows(std::string_view sql);
Lines Split(std::string_view text, char separator);
std::string Join(const Lines& lines, std::string_view separator);
}  // namespace sqltest
