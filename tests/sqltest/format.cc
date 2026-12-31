// SPDX-License-Identifier: MIT
#include "format.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <fstream>
#include <map>
#include <set>
#include <utility>

namespace sqltest {
Lines Split(std::string_view text, char separator) {
  Lines out;
  for (std::size_t from = 0;;) {
    const auto to = text.find(separator, from);
    out.emplace_back(text.substr(from, to - from));
    if (to == text.npos) return out;
    from = to + 1;
  }
}

std::string Join(const Lines& lines, std::string_view separator) {
  std::string out;
  for (std::size_t i = 0; i < lines.size(); ++i) {
    if (i) out += separator;
    out += lines[i];
  }
  return out;
}

Lines ReadLines(const std::filesystem::path& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) throw FormatError(1, "cannot read the file");
  Lines lines;
  for (std::string line; std::getline(in, line);) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    lines.push_back(line);
  }
  return lines;
}

std::size_t Width(std::string_view text) {
  return static_cast<std::size_t>(std::count_if(text.begin(), text.end(), [](char c) { return (c & 0xC0) != 0x80; }));
}

std::string Quote(std::string_view text, bool always) {
  bool plain = !always && !text.empty() && text != "NULL" && text.front() != ' ' && text.back() != ' ' &&
               text.find("  ") == text.npos && text.find('"') == text.npos;
  for (const unsigned char c : text) plain = plain && c >= 32 && c != 127;
  if (plain) return std::string(text);
  std::string out = "\"";
  for (const unsigned char c : text) {
    if (c == '"' || c == '\\') out += '\\', out += static_cast<char>(c);
    else if (c == '\n') out += "\\n";
    else if (c == '\t') out += "\\t";
    else if (c < 32 || c == 127) {
      char code[8];
      std::snprintf(code, sizeof(code), "\\x%02x", static_cast<unsigned>(c));
      out += code;
    } else out += static_cast<char>(c);
  }
  return out + '"';
}

Row SplitRow(std::string_view line) {
  while (!line.empty() && (line.back() == ' ' || line.back() == '\t')) line.remove_suffix(1);
  Row row(1);
  bool quoted = false;
  for (std::size_t i = 0; i < line.size(); ++i) {
    if (!quoted && (line[i] == '\t' || line.substr(i, 2) == "  ")) {
      i = line.find_first_not_of(" \t", i) - 1;
      row.emplace_back();
      continue;
    }
    if (line[i] == '"') quoted = !quoted;
    row.back() += line[i];
    if (quoted && line[i] == '\\' && i + 1 < line.size()) row.back() += line[++i];
  }
  return row;
}

Lines AlignRows(const std::vector<Row>& rows) {
  constexpr std::size_t kMost = 60;  // A long text does not push the other columns to the right.
  std::vector<std::size_t> widths;
  for (const auto& row : rows) {
    widths.resize(std::max(widths.size(), row.size()));
    for (std::size_t c = 0; c < row.size(); ++c)
      if (const auto width = Width(row[c]); width <= kMost) widths[c] = std::max(widths[c], width);
  }
  Lines out;
  for (const auto& row : rows) {
    auto& line = out.emplace_back();
    for (std::size_t c = 0; c < row.size(); ++c) {
      line += row[c];
      if (c + 1 < row.size()) line.append(std::max(widths[c], Width(row[c])) - Width(row[c]) + 2, ' ');
    }
  }
  return out;
}

std::size_t Number(std::string_view text) {
  std::size_t number = 0;
  const auto* const end = text.data() + text.size();
  const auto [rest, error] = std::from_chars(text.data(), end, number);
  return error == std::errc{} && rest == end ? number : 0;
}

bool OrdersRows(std::string_view sql) {
  int depth = 0;
  std::string word, previous;
  for (std::size_t i = 0; i <= sql.size(); ++i) {
    const char c = i < sql.size() ? sql[i] : ' ';
    if (std::isalnum(static_cast<unsigned char>(c)) || c == '_') {
      word += static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
      continue;
    }
    if (!word.empty()) {
      if (!depth && word == "BY" && previous == "ORDER") return true;
      previous = std::exchange(word, {});
    }
    if (c == '\'' || c == '"') i = std::min(sql.find(c, i + 1), sql.size());
    else if (sql.substr(i, 2) == "--") i = std::min(sql.find('\n', i), sql.size());
    else if (sql.substr(i, 2) == "/*") i = std::min(sql.find("*/", i + 2), sql.size() - 1) + 1;
    else depth += (c == '(') - (c == ')');
  }
  return false;
}

namespace {
// What an engine reports about a statement that a user got wrong. A test cannot ask for the other two, Internal and Cancelled.
constexpr std::array kErrorKinds{"Invalid", "Type", "NotImplemented", "ResourceLimit", "IO"};

// Words have spaces between them. One in double quotes can have spaces itself.
Lines Words(const std::string& line, std::size_t number) {
  Lines words;
  for (std::size_t i = 0;;) {
    i = line.find_first_not_of(" \t", i);
    if (i == line.npos) return words;
    const bool quoted = line[i] == '"';
    const auto from = i + quoted, to = line.find_first_of(quoted ? "\"" : " \t", from);
    if (quoted && to == line.npos) throw FormatError(number, "a word begins with \" and does not end with it");
    words.push_back(line.substr(from, to - from));
    if (to == line.npos) return words;
    i = to + quoted;
  }
}

constexpr const char* kNoQuery = "a query with its answer has to follow `answers with`";

class Parser {
 public:
  explicit Parser(const Lines& lines) : lines_(lines) {}

  // Up to the end of the file, or of the loop that begins on line `loop`.
  void Records(std::vector<Record>& out, std::size_t loop = 0) {
    std::string differs;
    std::size_t limit = 0;
    std::size_t comment = 0;  // The first line of the comment right above.
    while (at_ < lines_.size()) {
      const auto& text = lines_[at_++];
      line_ = at_;
      if (text.empty()) {
        if (!differs.empty()) Fail("a statement or a query has to follow `skipif`");
        if (limit) Fail(kNoQuery);
        comment = 0;
        continue;
      }
      if (!comment) comment = line_;
      if (text[0] == '#') continue;
      const auto words = Words(text, line_);
      const auto word = words.empty() ? "" : words[0];
      if (word == "skipif") {
        if (words != Lines{"skipif", "duckdb"}) Fail("only `skipif duckdb` is known. It says that DuckDB gives another answer");
        for (auto i = comment; i < line_; ++i)
          if (lines_[i - 1][0] == '#') differs += (differs.empty() ? "" : " ") + lines_[i - 1].substr(std::min(lines_[i - 1].size(), std::size_t{2}));
        if (differs.empty()) Fail("say why DuckDB differs, in a comment on the line above");
        continue;
      }
      if (word == "answers") {
        if (limit) Fail("the query already has a line `answers with`");
        if (words.size() != 4 || words[1] != "with" || words[3] != "KiB" || !(limit = Number(words[2])))
          Fail("write it like this, with a whole number: `answers with 160 KiB`");
        continue;
      }
      if (word == "endloop" || word == "foreach") {
        if (!differs.empty()) Fail("a statement or a query has to follow `skipif`");
        if (limit) Fail(kNoQuery);
        if (word == "foreach") Loop(words, out);
        else if (words.size() != 1) Fail("`endloop` stands alone");
        else if (loop) return;
        else Fail("`endloop` without a `foreach`");
        comment = 0;
        continue;
      }
      if (word == "file") {
        if (words.size() != 2) Fail("write it like this: `file library/bars.sancho`");
        if (!differs.empty() || limit) Fail("a file stands by itself");
        Lines body;
        for (; at_ < lines_.size() && lines_[at_] != "----"; ++at_) body.push_back(Fill(at_));
        if (at_++ == lines_.size()) Fail("a line ---- is missing behind the file");
        auto files = files_ ? *files_ : std::map<std::string, std::string>();
        files.insert_or_assign(words[1], Join(body, "\n"));
        files_ = std::make_shared<const std::map<std::string, std::string>>(std::move(files));
        comment = 0;
        continue;
      }
      Record record;
      record.first = std::exchange(comment, 0), record.line = line_, record.duckdb_differs = std::exchange(differs, {});
      record.limit = std::exchange(limit, 0);
      if (record.limit && (word != "query" || words.back() == "same")) Fail(kNoQuery);
      if (word == "statement") Statement(words, record);
      else if (word == "query") Query(words, record);
      else if (word == "program") Program(words, record);
      else Fail("a test begins with `statement`, `query`, `program` or `file`, and not with `" + word + "`. An empty line ends a test, so SQL cannot have one");
      std::string names;
      for (const auto& [name, value] : variables_) names += (names.empty() ? "" : ", ") + name + " = " + value;
      record.loop = names;
      out.push_back(std::move(record));
    }
    if (loop) throw FormatError(loop, "this loop has no `endloop`");
    if (!differs.empty()) Fail("a statement or a query has to follow `skipif`");
    if (limit) Fail(kNoQuery);
  }

 private:
  [[noreturn]] void Fail(const std::string& message) const { throw FormatError(line_, message); }

  // With the values of the loops around it.
  std::string Fill(std::size_t line) {
    const auto& text = lines_[line];
    std::string out;
    for (std::size_t from = 0;;) {
      const auto start = text.find("${", from), end = start == text.npos ? text.npos : text.find('}', start);
      out += text.substr(from, end == text.npos ? text.npos : start - from);
      if (end == text.npos) return out;
      const auto name = text.substr(start + 2, end - start - 2);
      from = end + 1;
      if (name == "folder") {
        out += kRunFolder;
        continue;
      }
      const auto value = variables_.find(name);
      if (value == variables_.end()) throw FormatError(line + 1, "no loop sets ${" + name + "}");
      out += value->second;
      used_.insert(name);
    }
  }

  // The SQL, and behind ---- the lines of the answer.
  Lines Body(Record& record, bool has_answer) {
    Lines sql, answer;
    for (; at_ < lines_.size() && (record.program || !lines_[at_].empty()) && lines_[at_] != "----"; ++at_) sql.push_back(Fill(at_));
    if (sql.empty()) Fail((record.program ? "the program" : "the SQL") + std::string(" is missing. It begins on the next line"));
    record.sql = Join(sql, "\n");
    if (at_ < lines_.size() && lines_[at_] == "----") {
      if (!has_answer)
        throw FormatError(at_ + 1, record.same ? "`query same` has no answer in the file, as a plain run gives it" : "`statement ok` and `statement count` have no answer. Use `query` for rows");
      for (record.answer = ++at_; at_ < lines_.size() && !lines_[at_].empty(); ++at_) answer.push_back(Fill(at_));
    } else if (has_answer) {
      Fail("a line ---- is missing behind the SQL, and the answer below it");
    }
    record.end = at_;
    return answer;
  }

  // After `statement error` or `program error`.
  void Error(const Lines& words, Record& record) {
    if (words.size() != 3 || std::ranges::find(kErrorKinds, words[2]) == kErrorKinds.end())
      Fail("`" + words[0] + " error` needs one kind of error: " + Join({kErrorKinds.begin(), kErrorKinds.end()}, ", "));
    record.error_kind = words[2];
    record.error_text = Join(Body(record, true), "\n");
  }

  void Statement(const Lines& words, Record& record) {
    const auto what = words.size() > 1 ? words[1] : "";
    if (what == "error") {
      Error(words, record);
    } else if (what == "count" && words.size() == 3) {
      int64_t count = 0;
      const auto* const end = words[2].data() + words[2].size();
      if (const auto [rest, error] = std::from_chars(words[2].data(), end, count); error != std::errc{} || rest != end || count < 0)
        Fail("`statement count` needs the number of rows that change");
      record.count = count;
      Body(record, false);
    } else if (what == "ok" && words.size() == 2) {
      Body(record, false);
    } else Fail("`statement` needs one of these: ok, count NUMBER, error KIND");
  }

  void Answer(Record& record) {
    for (const auto& line : Body(record, true)) record.expected.push_back(SplitRow(line));
    for (std::size_t i = 1; i < record.expected.size(); ++i)
      if (const auto values = record.expected[i].size(), columns = record.expected[0].size(); values != columns)
        throw FormatError(record.answer + i + 1, "a row with " + std::to_string(values) + (values == 1 ? " value" : " values") + " under " +
                                                     std::to_string(columns) + (columns == 1 ? " column" : " columns") + ". Two spaces separate them");
  }

  // A program always says in which order its rows come.
  void Program(const Lines& words, Record& record) {
    record.program = true;
    record.files = files_;
    if (!record.duckdb_differs.empty()) Fail("DuckDB never runs a program, so leave out `skipif duckdb`");
    if (words.size() > 1 && words[1] == "error") {
      Error(words, record);
      return;
    }
    if (words.size() != 1) Fail("`program` stands alone, or before `error KIND`");
    record.query = true;
    Answer(record);
  }

  void Query(const Lines& words, Record& record) {
    record.query = true;
    if (words.size() > 2 || (words.size() == 2 && words[1] != "rowsort" && words[1] != "nosort" && words[1] != "same"))
      Fail("`query` can have one more word: rowsort if the rows can come in any order, or nosort. Or same, for a query without an answer");
    if (words.size() == 2 && words[1] == "same") {
      record.same = true;
      Body(record, false);
      record.rowsort = !OrdersRows(record.sql);
      return;
    }
    if (words.size() == 2) (words[1] == "rowsort" ? record.rowsort : record.nosort) = true;
    Answer(record);
    const bool ordered = OrdersRows(record.sql);
    if (ordered && (record.rowsort || record.nosort)) Fail("the query has an ORDER BY, so its rows are compared in order. Leave `" + words[1] + "` out");
    if (!ordered && !record.rowsort && !record.nosort && record.expected.size() > 2) Fail(kNoOrder);
  }

  void Loop(const Lines& words, std::vector<Record>& out) {
    if (words.size() < 4) Fail("`foreach` needs a name and at least two values");
    const auto& name = words[1];
    if (name.find_first_not_of("abcdefghijklmnopqrstuvwxyz_") != name.npos) Fail("the name of a loop has small letters only");
    if (std::set<std::string>(words.begin() + 2, words.end()).size() != words.size() - 2) Fail("a value is there twice");
    if (name == "folder") Fail("${folder} is the folder of the run, so a loop needs another name");
    if (variables_.count(name)) Fail("an outer loop has the name " + name + ", too");
    const auto start = line_, body = at_, records = out.size();
    for (std::size_t i = 2; i < words.size(); ++i) {
      at_ = body, line_ = start;
      variables_[name] = words[i];
      Records(out, start);
    }
    variables_.erase(name);
    if (out.size() == records) throw FormatError(start, "the loop has no tests");
    if (!used_.erase(name)) throw FormatError(start, "nothing in the loop uses ${" + name + "}");
  }

  const Lines& lines_;
  std::size_t at_ = 0, line_ = 1;
  std::map<std::string, std::string> variables_;
  std::set<std::string> used_;
  std::shared_ptr<const std::map<std::string, std::string>> files_;  // Those above, for the programs below.
};
}  // namespace

std::vector<Record> Parse(const Lines& lines) {
  std::vector<Record> records;
  Parser(lines).Records(records);
  if (records.empty()) throw FormatError(1, "the file has no tests");
  return records;
}
}  // namespace sqltest
