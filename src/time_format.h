// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "quixote/batch.h"

namespace quixote::detail {

// A date and a time of day.
struct Moment {
  int64_t days, year;  // Since 1970, and of the calendar.
  int month, day;
  int64_t second, nanos;  // Since midnight, and since the second.
};

// A strftime or strptime format with the specifiers DuckDB has, read once when an
// expression is bound. Every field is in UTC.
class TimeFormat {
 public:
  // Throw EngineError for a format that is empty, ends in % or has an unknown
  // specifier, and, for parsing, one whose field cannot be turned into a time.
  static std::shared_ptr<const TimeFormat> ForFormatting(std::string_view format);
  static std::shared_ptr<const TimeFormat> ForParsing(std::string_view format);

  // The type that parsing yields: a UTC timestamp when the text has an offset (%z), and
  // nanoseconds when it has them (%n).
  Type parsed_type() const;

  // Writes a moment and returns the end of its text. It can use most_bytes() in all.
  char* Format(const Moment& moment, bool with_zone, char* at) const;
  size_t most_bytes() const { return most_bytes_; }
  // Reads all of `text`, apart from space around it, as a value of parsed_type().
  bool Parse(std::string_view text, int64_t& out) const;

 private:
  struct Piece {
    char specifier = 0;  // 0: literal text
    bool padded = true;
    std::string literal;
  };
  explicit TimeFormat(std::string_view format);
  std::vector<Piece> pieces_;
  size_t most_bytes_ = 0;
};

}  // namespace quixote::detail
