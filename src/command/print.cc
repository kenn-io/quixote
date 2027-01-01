// SPDX-License-Identifier: MIT
#include "command/print.h"

#include <algorithm>
#include <cstdio>
#include <utility>
#include <vector>

#include "command/cells.h"

namespace quixote::command {
namespace {
std::string AsIs(std::string_view text, bool) { return std::string(text); }
std::string ForTable(std::string_view text, bool nested) {
  if (!nested) return Visible(text);
  std::string out = "\"";
  for (const char c : text) {
    if (c == '"' || c == '\\') out += '\\';
    out += c;
  }
  return Visible(out + '"');
}

// In characters. One that takes two places on the screen counts as one.
std::size_t Width(std::string_view text) {
  return static_cast<std::size_t>(std::count_if(text.begin(), text.end(), [](char c) { return (c & 0xC0) != 0x80; }));
}

// The columns stand below each other, numbers at the right. The widths come from the first rows, so that nothing has to wait for the
// last one. A later value that is longer moves the rest of its own line.
class TablePrinter final : public Printer {
 public:
  explicit TablePrinter(const ArrowSchema& schema) {
    auto& names = first_.emplace_back();
    for (int64_t c = 0; c < schema.n_children; ++c) {
      names.push_back(Visible(schema.children[c]->name));
      numbers_.push_back(std::string_view("cCsSiIlLfgd").find(schema.children[c]->format[0]) != std::string_view::npos);
    }
  }

  void Rows(std::string& out, const ArrowSchema& schema, const ArrowArray& rows) override {
    std::vector<std::string> row(numbers_.size());
    for (int64_t i = 0; i < rows.length; ++i) {
      for (std::size_t c = 0; c < row.size(); ++c) row[c] = CellText(*schema.children[c], *rows.children[c], i + rows.offset, ForTable);
      if (begun_) {
        Line(out, row);
        continue;
      }
      for (const auto& value : row) bytes_ += value.size();
      first_.push_back(row);
      if (first_.size() > kFirstRows || bytes_ > kFirstBytes) Begin(out);
    }
  }

  void End(std::string& out) override {
    if (!begun_) Begin(out);
  }

 private:
  static constexpr std::size_t kFirstRows = 1000, kFirstBytes = 4 << 20;
  static constexpr std::size_t kMost = 60;  // A longer text does not push the columns of all other rows to the right.

  void Begin(std::string& out) {
    begun_ = true;
    for (const auto& row : first_) {
      widths_.resize(row.size());
      for (std::size_t c = 0; c < row.size(); ++c)
        if (const auto width = Width(row[c]); width <= kMost) widths_[c] = std::max(widths_[c], width);
    }
    Line(out, first_[0]);
    std::vector<std::string> dashes;
    for (const auto width : widths_) dashes.emplace_back(width, '-');
    Line(out, dashes);
    for (std::size_t i = 1; i < first_.size(); ++i) Line(out, first_[i]);
    first_ = {};
  }

  void Line(std::string& out, const std::vector<std::string>& row) const {
    for (std::size_t c = 0; c < row.size(); ++c) {
      const auto width = Width(row[c]), space = widths_[c] - std::min(widths_[c], width);
      if (c) out += "  ";
      if (numbers_[c]) out.append(space, ' ');
      out += row[c];
      if (!numbers_[c] && c + 1 < row.size()) out.append(space, ' ');
    }
    out += '\n';
  }

  std::vector<std::vector<std::string>> first_;  // The names, and the rows before the widths are known.
  std::vector<bool> numbers_;
  std::vector<std::size_t> widths_;
  std::size_t bytes_ = 0;
  bool begun_ = false;
};

// As in RFC 4180, but with a plain end of line. A NULL has no characters, and an empty text has quotes.
class CsvPrinter final : public Printer {
 public:
  explicit CsvPrinter(const ArrowSchema& schema) {
    for (int64_t c = 0; c < schema.n_children; ++c) Value(names_, schema.children[c]->name, c);
    names_ += '\n';
  }
  void Rows(std::string& out, const ArrowSchema& schema, const ArrowArray& rows) override {
    out += std::exchange(names_, {});
    for (int64_t i = rows.offset; i < rows.offset + rows.length; ++i) {
      for (int64_t c = 0; c < schema.n_children; ++c) {
        const auto& type = *schema.children[c];
        const auto& column = *rows.children[c];
        if (IsNull(type, column, i)) {
          if (c) out += ',';
        } else if (type.format[0] == '+') {
          // A list or a struct as JSON, so that a program can read it.
          json_.clear();
          AppendJson(json_, type, column, i);
          Value(out, json_, c);
        } else {
          Value(out, CellText(type, column, i, AsIs), c);
        }
      }
      out += '\n';
    }
  }
  void End(std::string& out) override { out += std::exchange(names_, {}); }

 private:
  static void Value(std::string& out, std::string_view text, int64_t column) {
    if (column) out += ',';
    if (!text.empty() && text.find_first_of(",\"\r\n") == text.npos) {
      out += text;
      return;
    }
    out += '"';
    for (const char c : text) {
      if (c == '"') out += '"';
      out += c;
    }
    out += '"';
  }
  std::string names_, json_;
};

// One object for each row.
class JsonPrinter final : public Printer {
 public:
  explicit JsonPrinter(const ArrowSchema& schema) {
    for (int64_t c = 0; c < schema.n_children; ++c) {
      auto& key = keys_.emplace_back(c ? ", " : "{");
      AppendJsonText(key, schema.children[c]->name);
      key += ": ";
    }
  }
  void Rows(std::string& out, const ArrowSchema& schema, const ArrowArray& rows) override {
    for (int64_t i = rows.offset; i < rows.offset + rows.length; ++i) {
      for (std::size_t c = 0; c < keys_.size(); ++c) {
        out += keys_[c];
        AppendJson(out, *schema.children[c], *rows.children[c], i);
      }
      out += "}\n";
    }
  }
  void End(std::string&) override {}

 private:
  std::vector<std::string> keys_;  // With what stands before and after them.
};
}  // namespace

std::unique_ptr<Printer> MakePrinter(Format format, const ArrowSchema& schema) {
  switch (format) {
    case Format::Csv: return std::make_unique<CsvPrinter>(schema);
    case Format::JsonLines: return std::make_unique<JsonPrinter>(schema);
    case Format::Table: break;
  }
  return std::make_unique<TablePrinter>(schema);
}

std::string Visible(std::string_view text, bool keep_lines) {
  std::string out;
  for (std::size_t i = 0; i < text.size(); ++i) {
    const auto c = static_cast<unsigned char>(text[i]);
    // U+0080 to U+009F are control characters, too, and have two bytes.
    const bool second = c == 0xC2 && i + 1 < text.size() && static_cast<unsigned char>(text[i + 1]) < 0xA0;
    if (keep_lines && c == '\n') out += '\n';
    else if (c == '\n') out += "\\n";
    else if (c == '\t') out += "\\t";
    else if (c == '\r') out += "\\r";
    else if (c < 32 || c == 127 || second) {
      char code[8];
      std::snprintf(code, sizeof(code), "\\x%02x", static_cast<unsigned>(second ? static_cast<unsigned char>(text[++i]) : c));
      out += code;
    } else out += text[i];
  }
  return out;
}
}  // namespace quixote::command
