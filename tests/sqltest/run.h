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
  // Even a few rows are divided among all threads and joins, as if there were millions of them, and there is a directory for
  // what does not fit into memory.
  bool stress = false;
  // If not 0, one thread runs all steps in an order that this number decides. After some of its wakes, a context stands still
  // until the others have gone as far as they can. See tests/support/stands_at_wakes.h.
  std::size_t order = 0;
  // For each query, in KiB, or 0 for no small limit. It gives the right answer or says that it needs more memory. Statements
  // that change tables have no limit.
  std::size_t memory = 0;
  // If not 0, each query begins with so many KiB, and begins again if it needs more. See src/small_start.h.
  std::size_t small_start = 0;
};

struct Failure {
  std::size_t line = 0;
  std::string message{}, sql{}, loop{};
  std::string engine_says{};              // An error.
  std::vector<Row> expected{}, actual{};  // The rows of a query, with their columns.
};

struct Result {
  std::size_t queries = 0, statements = 0;  // Those that ran.
  std::size_t spilled = 0, limited = 0;     // Queries that wrote to disk, and those that needed more memory.
  std::vector<Failure> failures{};
  std::vector<Record> unanswered{};  // Queries without an answer, now with the one of the engine. Each is a failure, too.
};

// Whether contexts can stand still on this system. If not, nobody does with Settings::order.
bool ContextsCanStand();

// Hears the line of each test before it runs.
using At = std::function<void(std::size_t)>;

// The tests of a file. With a line only the one there, and all statements before it.
std::vector<Record> Choose(const Lines& lines, std::size_t only);
// Runs the file once in the plain way, with one thread and much memory, and gives each `query same` the answer of that. Returns
// those that failed. Does nothing if the file has none.
std::vector<Failure> AnswerPlainly(std::vector<Record>& records, const At& at);
// `end` is the last line of the file.
Result RunTests(std::vector<Record> records, std::size_t end, const Settings& settings, const At& at);
}  // namespace sqltest
