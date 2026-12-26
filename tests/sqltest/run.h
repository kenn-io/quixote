// SPDX-License-Identifier: MIT
// Runs the tests of one file.
#pragma once
#include <cstddef>
#include <functional>
#include <string>
#include <vector>

#include "format.h"

namespace sqltest {
struct Settings {
  std::size_t threads = 4;
  // Even a few rows are divided among all threads and joins, as if there were millions of them.
  bool stress = false;
};

struct Failure {
  std::size_t line = 0;
  std::string message{}, sql{}, loop{};
  std::string engine_says{};              // An error.
  std::vector<Row> expected{}, actual{};  // The rows of a query, with their columns.
};

struct Result {
  std::size_t queries = 0, statements = 0;  // Those that ran.
  std::vector<Failure> failures{};
  std::vector<Record> unanswered{};  // Queries without an answer, now with the one of the engine. Each is a failure, too.
};

// With a line, only the test there runs, after all statements before it. `at` hears the line of each test before it runs.
Result RunLines(const Lines& lines, std::size_t only, const Settings& settings, const std::function<void(std::size_t)>& at);
}  // namespace sqltest
