// SPDX-License-Identifier: MIT
// The three ways in which the program `quixote` writes the rows of a result.
#pragma once
#include <memory>
#include <string>
#include <string_view>

#include "quixote/batch.h"
#include "quixote/interchange.h"

namespace quixote::command {
enum class Format { Table, Csv, JsonLines };

class Printer {
 public:
  virtual ~Printer() = default;
  // Each adds to `out` what can be written by now. The schema is that of MakePrinter().
  virtual void Rows(std::string& out, const ArrowSchema& schema, const ArrowArray& rows) = 0;
  virtual void End(std::string& out) = 0;
};
std::unique_ptr<Printer> MakePrinter(Format format, const ArrowSchema& schema);

// The first rows of a result under the names and types of its columns, and how many there are. For somebody who wants a look at it:
// long values are cut, and there are no more columns than fit beside each other.
std::string Preview(const Table& result);

// A text for a terminal: control characters, which could move the cursor or start a new line, are written as \n, \x1b and so on.
std::string Visible(std::string_view text, bool keep_lines = false);
}  // namespace quixote::command
