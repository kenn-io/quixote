// SPDX-License-Identifier: MIT
#include "show.h"

#include <algorithm>
#include <utility>

namespace sqltest {
namespace {
constexpr std::size_t kValue = 50, kLine = 200, kLines = 20, kChanges = 20;

bool Begins(const std::string& text, std::size_t at) { return at == text.size() || (text[at] & 0xC0) != 0x80; }  // A character.

// So many characters of a text, from this byte on.
std::string Cut(const std::string& text, std::size_t width, std::size_t from = 0) {
  if (Width(text) <= width) return text;
  while (!Begins(text, from)) --from;
  std::size_t end = from;
  for (std::size_t left = width; end < text.size(); ++end)
    if (Begins(text, end) && !left--) break;
  return (from ? "..." : "") + text.substr(from, end - from) + (end < text.size() ? "..." : "");
}

// Cuts two long values so that their first difference can be seen.
void CutBoth(std::string& a, std::string& b) {
  const auto same = static_cast<std::size_t>(std::mismatch(a.begin(), a.end(), b.begin(), b.end()).first - a.begin());
  const auto from = same > kValue / 2 ? same - kValue / 2 : 0;
  a = Cut(a, kValue, std::min(from, a.size())), b = Cut(b, kValue, std::min(from, b.size()));
}

struct Change {
  char sign;  // '-' for a row that the file expects, '+' for one that the engine gave, or ' ' for both.
  Row row;
};

// How to get from one list of rows to the other with few changes.
std::vector<Change> Difference(const std::vector<Row>& expected, const std::vector<Row>& actual) {
  const auto least = std::min(expected.size(), actual.size());
  std::size_t from = 0, to = 0;
  while (from < least && expected[from] == actual[from]) ++from;
  while (to < least - from && expected[expected.size() - 1 - to] == actual[actual.size() - 1 - to]) ++to;
  std::vector<Change> out;
  for (std::size_t i = 0; i < from; ++i) out.push_back({' ', expected[i]});
  // The longest list of rows that both have in this order, if a table of all pairs is not too large.
  const auto n = expected.size() - from - to, m = actual.size() - from - to;
  std::vector<std::vector<int>> common(n + 1, std::vector<int>(n * m <= 4'000'000 ? m + 1 : 0));
  const bool pairs = !common[0].empty();
  for (std::size_t i = n; pairs && i-- > 0;)
    for (std::size_t j = m; j-- > 0;)
      common[i][j] = expected[from + i] == actual[from + j] ? common[i + 1][j + 1] + 1 : std::max(common[i + 1][j], common[i][j + 1]);
  for (std::size_t i = 0, j = 0; i < n || j < m;) {
    if (i < n && j < m && expected[from + i] == actual[from + j]) out.push_back({' ', expected[from + i]}), ++i, ++j;
    else if (i < n && (j == m || !pairs || common[i + 1][j] >= common[i][j + 1])) out.push_back({'-', expected[from + i++]});
    else out.push_back({'+', actual[from + j++]});
  }
  for (std::size_t i = expected.size() - to; i < expected.size(); ++i) out.push_back({' ', expected[i]});
  return out;
}
}  // namespace

std::string Show(const std::string& place, const Failure& failure, const std::string& again, bool color) {
  const auto paint = [&](const char* code, const std::string& text) { return color ? "\x1b[" + std::string(code) + "m" + text + "\x1b[0m" : text; };
  std::string out = paint("1", place) + "  " + paint("31", failure.message) + "\n";
  const auto text = [&](const std::string& all) {
    const auto lines = Split(all, '\n');
    for (std::size_t i = 0; i < std::min(lines.size(), kLines); ++i) out += "    " + Cut(lines[i], kLine) + "\n";
    if (lines.size() > kLines) out += "    ... and " + std::to_string(lines.size() - kLines) + " more lines\n";
  };
  if (!failure.sql.empty()) text(failure.sql);
  if (!failure.loop.empty()) out += "\n    with " + failure.loop + "\n";
  if (!failure.engine_says.empty()) out += "\n", text(failure.engine_says);
  if (!failure.actual.empty()) {
    const auto changes = Difference(failure.expected, failure.actual);
    // The changed rows with two others around each, and always the names of the columns.
    std::vector<bool> shown(changes.size());
    std::size_t changed = 0;
    for (std::size_t i = 0; i < changes.size(); ++i)
      if (changes[i].sign != ' ' && ++changed <= kChanges)
        for (std::size_t j = i < 2 ? 0 : i - 2; j < std::min(changes.size(), i + 3); ++j) shown[j] = true;
    shown[0] = true;
    std::vector<Row> rows;
    for (std::size_t i = 0; i < changes.size(); ++i) {
      if (!shown[i]) continue;
      rows.push_back(changes[i].row);
      auto &row = rows.back(), &before = rows[rows.size() - (rows.size() > 1 ? 2 : 1)];
      if (i && changes[i - 1].sign == '-' && changes[i].sign == '+' && row.size() == before.size())
        for (std::size_t c = 0; c < row.size(); ++c) before[c] = changes[i - 1].row[c], CutBoth(before[c], row[c]);
      else
        for (auto& value : row) value = Cut(value, kValue);
    }
    const auto lines = AlignRows(rows);
    out += "\n";
    bool named[2] = {};
    std::size_t hidden = 0, line = 0;
    const auto skip = [&] {
      if (hidden) out += "      ... " + std::to_string(hidden) + " more\n";
      hidden = 0;
    };
    for (std::size_t i = 0; i < changes.size(); ++i) {
      if (!shown[i]) {
        ++hidden;
        continue;
      }
      skip();
      const char sign = changes[i].sign;
      auto row = std::string(1, sign) + " " + lines[line++];
      if (sign != ' ' && !std::exchange(named[sign == '+'], true)) row += sign == '-' ? "   <- expected" : "   <- got";
      out += "    " + (sign == ' ' ? row : paint(sign == '-' ? "31" : "32", row)) + "\n";
    }
    skip();
  }
  return out + "\n    again: " + again + "\n\n";
}
}  // namespace sqltest
