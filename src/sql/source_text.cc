// SPDX-License-Identifier: MIT
// The places of errors in the text of a statement, and the line that an error shows.
#include <algorithm>
#include <array>

#include "sql/ast.h"

namespace quixote::sql {
namespace {
// A character of a line, or a byte that is none.
struct Character {
  size_t size = 1;    // in bytes
  size_t width = 1;   // in a terminal
  bool valid = true;
};

// How many columns a terminal takes for a character.
size_t WidthOf(char32_t c) {
  struct Range { char32_t first, last; };
  // Marks that go on the letter before them, and what joins or selects the form of a symbol.
  constexpr std::array none{Range{0x300, 0x36F}, Range{0x200B, 0x200F}, Range{0x20D0, 0x20FF}, Range{0xFE00, 0xFE0F}};
  // Chinese, Japanese and Korean, and emoji.
  constexpr std::array two{Range{0x1100, 0x115F}, Range{0x2E80, 0xA4CF}, Range{0xAC00, 0xD7A3}, Range{0xF900, 0xFAFF},
                           Range{0xFE30, 0xFE6F}, Range{0xFF00, 0xFF60}, Range{0xFFE0, 0xFFE6}, Range{0x1F300, 0x1FAFF},
                           Range{0x20000, 0x3FFFD}};
  const auto in = [c](const Range& range) { return c >= range.first && c <= range.last; };
  return std::ranges::any_of(none, in) ? 0 : std::ranges::any_of(two, in) ? 2 : 1;
}

bool Continues(char c) { return (static_cast<unsigned char>(c) & 0xC0) == 0x80; }

Character CharacterAt(std::string_view line, size_t at) {
  const auto first = static_cast<unsigned char>(line[at]);
  if (first < 0x80) return {};
  const size_t size = first >= 0xF0 && first < 0xF8 ? 4 : first >= 0xE0 ? 3 : first >= 0xC0 ? 2 : 0;
  if (!size || first >= 0xF8 || at + size > line.size()) return {.valid = false};
  char32_t c = first & (0x7F >> size);
  for (size_t i = 1; i < size; ++i) {
    if (!Continues(line[at + i])) return {.valid = false};
    c = c << 6 | (static_cast<unsigned char>(line[at + i]) & 0x3F);
  }
  return {size, WidthOf(c), true};
}

// Generated SQL can be one line of a megabyte.
constexpr size_t kShown = 80;
constexpr size_t kShownBefore = 30;  // at least, if there is more on both sides
constexpr std::string_view kLine = "LINE ";

// The part of a line around the byte `mark`, and a second line that has a mark below it.
std::string Show(std::string_view line, size_t mark, const std::string& label) {
  size_t from = mark, before = 0;
  while (from && before < kShown) {
    do --from; while (from && Continues(line[from]));
    ++before;
  }
  size_t to = mark, after = 0;
  for (; to < line.size() && after < kShown; ++after) to += CharacterAt(line, to).size;
  if (before + after > kShown) {
    const size_t kept = std::min(before, std::max(kShownBefore, kShown - after));
    for (; before > kept; --before) from += CharacterAt(line, from).size;
    for (to = mark, after = 0; to < line.size() && before + after < kShown; ++after) to += CharacterAt(line, to).size;
  }
  std::string shown = label + (from ? "..." : "");
  size_t left = shown.size();
  for (size_t at = from; at < to;) {
    const auto c = CharacterAt(line, at);
    if (at < mark) left += c.width;
    const auto byte = static_cast<unsigned char>(line[at]);
    if (!c.valid) shown += '?';
    else if (byte < 0x20 || byte == 0x7F) shown += ' ';  // A tab would move the mark.
    else shown += line.substr(at, c.size);
    at += c.size;
  }
  if (to < line.size()) shown += "...";
  return shown + "\n" + std::string(left, ' ') + "^";
}
}  // namespace

size_t SqlText::Line(size_t offset) const {
  return 1 + static_cast<size_t>(std::count(sql_.begin(), sql_.begin() + static_cast<ptrdiff_t>(offset), '\n'));
}

Position SqlText::At(size_t line, size_t column) const {
  size_t at = 0;
  for (; line > 1 && at < sql_.size(); ++at) line -= sql_[at] == '\n';
  for (; column > 1 && at < sql_.size() && sql_[at] != '\n'; --column) {
    do ++at; while (at < sql_.size() && Continues(sql_[at]));
  }
  return {at, this};
}

std::string SqlText::Describe(uint64_t at, const std::string& message) const {
  const auto text = std::string_view(sql_);
  const auto offset = std::min<size_t>(at, text.size());
  const auto newline = text.substr(0, offset).rfind('\n');
  const auto begin = newline == std::string_view::npos ? 0 : newline + 1;
  auto line = text.substr(begin, text.find('\n', offset) - begin);
  if (line.ends_with('\r')) line.remove_suffix(1);
  const auto mark = std::min(offset - begin, line.size());
  // In characters, as an editor counts them.
  const auto column = 1 + std::ranges::count_if(line.substr(0, mark), [](char c) { return !Continues(c); });
  const auto number = std::to_string(Line(offset));
  auto error = "SQL error at line " + number + ", column " + std::to_string(column);
  if (!view_.empty()) error += " of view '" + view_ + "'";
  {
    const std::lock_guard lock(mutex_);
    if (several_names_) error += " of another statement";
    else if (!read_as_.empty()) error += " of the statement behind '" + read_as_ + "'";
  }
  error += ": " + message;
  if (line.find_first_not_of(" \t") == std::string_view::npos) return error;
  return error + "\n" + Show(line, mark, std::string(kLine) + number + ": ");
}

void SqlText::ReadAs(const std::string& name) const {
  const std::lock_guard lock(mutex_);
  several_names_ |= !read_as_.empty() && read_as_ != name;
  read_as_ = name;
}

detail::Place PlaceOf(Position pos) {
  if (!pos.offset) return {};
  return {pos.text, pos.offset};
}

bool SqlText::Describes(std::string_view message) const { return message.starts_with("SQL error at line "); }

bool NamesPlace(const EngineError& error) { return std::string_view(error.what()).starts_with("SQL error at line "); }

std::string AddToMessage(std::string error, const std::string& more) {
  // The last two lines are the one shown and its mark, if there is one. A message can have several lines itself.
  auto end = error.size();
  if (const auto mark = error.rfind('\n'); mark != std::string::npos && mark && error.ends_with('^'))
    if (const auto line = error.rfind('\n', mark - 1); line != std::string::npos && error.compare(line + 1, kLine.size(), kLine) == 0) end = line;
  return error.insert(end, more);
}

[[noreturn]] void Fail(Position pos, std::string message, ErrorCode code) {
  throw EngineError(code, pos.text ? pos.text->Describe(pos.offset, message) : "SQL error: " + message);
}
}  // namespace quixote::sql
