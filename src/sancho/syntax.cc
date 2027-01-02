// SPDX-License-Identifier: MIT
#include "sancho/syntax.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <tuple>
#include <unordered_map>
#include <utility>

#include "decimal.h"
#include "plan_work.h"
#include "sancho/core.h"
#include "sancho/words.h"
#include "stack_guard.h"
#include "temporal.h"
#include "utf8_check.h"

namespace quixote::sancho {
namespace {
std::string TextOf(const std::optional<std::string>& file, std::size_t line, std::size_t column, const std::string& message, const std::string& hint) {
  return "Sancho error" + (file ? " in " + *file : std::string()) + " at line " + std::to_string(line) + ", column " + std::to_string(column) + ": " + message + (hint.empty() ? "" : "\n    " + hint);
}
}  // namespace
Mistake::Mistake(SanchoMistake what)
    : EngineError(what.kind, TextOf(what.file, what.line, what.column, what.message + InFunctions(what.uses, what.file), what.hint)), parts_(std::make_shared<const SanchoMistake>(std::move(what))) {}

std::size_t Files::Of(std::size_t line) const {
  const auto after = std::ranges::upper_bound(files, line, {}, &File::first_line);
  return static_cast<std::size_t>(after - files.begin()) - (after != files.begin());
}

namespace {
// No program has this sign in a name.
constexpr char kOfFile = '\x1f';
}  // namespace
std::string NameIn(std::size_t file, const std::string& name) { return file ? name + kOfFile + std::to_string(file) : name; }
std::string Shown(std::string text) {
  for (auto at = text.find(kOfFile); at != text.npos; at = text.find(kOfFile, at)) {
    auto end = at + 1;
    while (end < text.size() && text[end] >= '0' && text[end] <= '9') ++end;
    text.erase(at, end - at);
  }
  return text;
}

namespace {
constinit thread_local const Uses* current_uses = nullptr;
constinit thread_local const Files* current_files = nullptr;


}  // namespace
InFile FileOf(std::size_t line) {
  if (!current_files || current_files->files.empty()) return {line};
  const auto& file = current_files->files[current_files->Of(line)];
  return {line - file.first_line + 1, file.path.empty() ? std::nullopt : std::optional(file.path)};
}
UsesScope::UsesScope(const Uses& uses, const Files& files) : previous_(std::exchange(current_uses, &uses)), files_(std::exchange(current_files, &files)) {}
UsesScope::~UsesScope() { current_uses = previous_, current_files = files_; }

std::string Message(Place place, const std::string& message, const std::string& hint) {
  const auto [line, file] = FileOf(place.line);
  return TextOf(file, line, place.column, Shown(message), Shown(hint));
}
std::string LineOf(Place place, Place from) {
  const auto at = FileOf(place.line);
  return "line " + std::to_string(at.line) + (at.file && at.file != FileOf(from.line).file ? " of " + *at.file : "");
}

std::vector<SanchoMistake::Use> UsesOf(const Uses& uses, std::uint32_t use) {
  std::vector<SanchoMistake::Use> out;
  for (; use && use < uses.size(); use = uses[use].inside) {
    const auto& at = uses[use].place;
    auto [line, file] = FileOf(at.line);
    out.push_back({Shown(*uses[use].function), line, at.column, line, at.column + at.length, std::move(file)});
  }
  std::ranges::reverse(out);
  return out;
}
std::string InFunctions(const std::vector<SanchoMistake::Use>& uses, const std::optional<std::string>& file) {
  const bool files = file || std::ranges::any_of(uses, [](const auto& use) { return use.file.has_value(); });
  constexpr std::size_t kMostNamed = 4;
  std::string out;
  for (std::size_t i = 0; i < uses.size(); ++i) {
    if (uses.size() > kMostNamed && i == kMostNamed - 1) {
      out += ", in " + std::to_string(uses.size() - kMostNamed) + " more";
      i = uses.size() - 1;
    }
    out += (i ? ", in `" : "\n    in `") + uses[i].function + "`, used in line " + std::to_string(uses[i].line) + ", column " + std::to_string(uses[i].column);
    if (files) out += " of " + uses[i].file.value_or("the program");
  }
  return out;
}

void Refuse(Place place, const std::string& message, const std::string& hint, ErrorCode code) {
  auto [line, file] = FileOf(place.line);
  SanchoMistake mistake{.kind = code, .line = line, .column = place.column, .end_line = line, .end_column = place.column + place.length, .file = std::move(file), .message = Shown(message), .hint = Shown(hint)};
  if (current_uses) mistake.uses = UsesOf(*current_uses, place.use);
  throw Mistake(std::move(mistake));
}
void NotYet(Place place, const std::string& what, const std::string& hint) {
  Refuse(place, what + " is not supported yet", hint, ErrorCode::NotImplemented);
}

constexpr std::size_t kMostLevels = 1000, kMostNested = 500;
std::size_t MostLevels() { return detail::DepthLimit(kMostLevels); }

namespace {
[[noreturn]] void TooDeep(Place place, std::size_t most) {
  Refuse(place, "an expression is more than " + std::to_string(most) + " levels deep", "give a part of it a name with `let`");
}
}  // namespace

void NeedSettled(const Node& body, const std::string& name) {
  std::vector<const Node*> rows;  // Those around that have a name.
  const auto walk = [&](const Node& node, const auto& self) -> void {
    detail::CheckStack();  // Whoever has made the body has counted its nodes as work.
    if (node.kind == Node::Kind::Name || node.kind == Node::Kind::Table || node.kind == Node::Kind::Source)
      throw EngineError(ErrorCode::Internal, "'" + node.text + "' in `" + name + "` has no meaning of its own");
    const auto& parts = node.parts;
    const auto named = [&](const Node* r) { return r->alias == parts[0]->text && r->place.use == parts[0]->place.use; };
    if (node.kind != Node::Kind::Column || parts[0]->kind != Node::Kind::Name || std::ranges::none_of(rows, named))
      for (const auto& part : parts) self(*part, self);
    for (const auto* bound : {&node.lower, &node.upper, &node.known, &node.valid_for, &node.over})
      if (*bound) self(**bound, self);
    if (node.along) {
      if (node.along->size) self(*node.along->size, self);
      for (const auto& peer : node.along->peers) self(*peer, self);
    }
    if (!node.condition) return;
    if (!node.alias.empty()) rows.push_back(&node);
    self(*node.condition, self);
    if (!node.alias.empty()) rows.pop_back();
  };
  walk(body, walk);
}

bool OverItsRows(const Node& node) {
  if (node.kind != Node::Kind::Call || !words::Has(words::kFunctionsOfRows, node.text) || node.along) return false;
  // A function inside of the arguments, such as `last(quotes of sym through ts)`, has rows of its own.
  const auto others = [](const Node& part, const auto& self) -> bool {
    detail::CheckStack();
    if (part.kind == Node::Kind::Rows) return true;
    if (part.kind == Node::Kind::Call && (words::Has(words::kFunctionsOfRows, part.text) || part.text == "exists")) return false;
    return std::ranges::any_of(part.parts, [&](const auto& p) { return self(*p, self); });
  };
  return std::ranges::none_of(node.parts, [&](const auto& part) { return others(*part, others); });
}

NodePtr WithDepth(Node node, std::size_t most_levels) {
  for (const auto& part : node.parts) node.depth = std::max(node.depth, part->depth + 1);
  for (const auto* bound : {&node.lower, &node.upper, &node.known, &node.valid_for, &node.condition})
    if (*bound) node.depth = std::max(node.depth, (*bound)->depth + 1);
  if (node.along)
    for (const auto& peer : node.along->peers) node.depth = std::max(node.depth, peer->depth + 1);
  if (node.depth > most_levels) TooDeep(node.place, most_levels);
  return std::make_shared<Node>(std::move(node));
}

WrittenOut::WrittenOut(Uses& uses, Use use, std::size_t most_levels, bool accepted, At at, const Names* tables)
    : uses_(uses), use_(static_cast<std::uint32_t>(uses.size())), most_levels_(most_levels), accepted_(accepted), at_(std::move(at)), tables_(tables), moved_{{0, use_}} {
  uses_.push_back(std::move(use));
}
NodePtr WrittenOut::Body(const Node& body, const Node* also, const Node* over) {
  also_ = also;
  over_ = over;
  return Copy(body, false);
}
NodePtr WrittenOut::Given(const Node& node) { return Copy(node, true); }

NodePtr WrittenOut::Copy(const Node& node, bool given) {
  constexpr std::size_t kMostWritten = 100'000;
  detail::CheckStack();
  detail::ChargePlanWork();
  if (++written_ > kMostWritten)
    Refuse(uses_[use_].place, "`" + *uses_[use_].function + "` has more than " + std::to_string(kMostWritten) + " parts when it is written out",
           "one that uses another one twice is twice as long: give a part a name with `let` in a table");
  if (!given && (node.kind == Node::Kind::Parameter || node.kind == Node::Kind::Field)) {
    auto value = at_(node, *this);
    copies_[&node] = value.get();
    return value;
  }
  const auto copy = [&](const NodePtr& part) { return part ? Copy(*part, given) : nullptr; };
  const auto place = [&](Place at) { return given ? at : Moved(at); };
  Node made{.kind = node.kind, .place = place(node.place), .text = node.text, .upper = copy(node.upper), .through = node.through,
            .lower = copy(node.lower), .known = copy(node.known), .from = node.from, .at = node.at, .valid = node.valid, .valid_for = copy(node.valid_for), .lower_word = node.lower_word,
            .upper_word = node.upper_word, .distinct = node.distinct, .condition = copy(node.condition), .over = copy(node.over), .alias = node.alias, .bare = given ? node.bare : nullptr,
            .accepted = node.accepted || (accepted_ && !given), .first = node.first, .sign = node.sign,
            .bracketed = node.bracketed};
  if (tables_ && !given && (node.kind == Node::Kind::Table || node.kind == Node::Kind::Source || node.kind == Node::Kind::Rows || node.kind == Node::Kind::ByKey))
    if (const auto stands_for = tables_->find(node.text); stands_for != tables_->end()) made.text = stands_for->second;
  for (const auto& part : node.parts) made.parts.push_back(copy(part));
  if (const auto& along = node.along) {
    made.along = std::make_unique<Along>(Along{along->way, place(along->place), copy(along->size), along->rows, {}});
    for (const auto& peer : along->peers) made.along->peers.push_back(copy(peer));
  }
  made.readings = node.readings;
  for (auto& reading : made.readings)
    for (auto& part : reading.parts) part = copies_.at(part);
  const bool over_its_rows = (also_ || over_) && !given && OverItsRows(node);
  if (over_ && over_its_rows) made.over = Given(*over_);
  if (also_ && over_its_rows) {
    auto more = Given(*also_);
    if (made.condition) {
      const auto at = more->place;
      Node both{.kind = Node::Kind::And, .place = at};
      both.parts.push_back(std::move(made.condition));
      both.parts.push_back(std::move(more));
      more = WithDepth(std::move(both), most_levels_);
    }
    made.condition = std::move(more);
  }
  auto out = WithDepth(std::move(made), most_levels_);
  copies_[&node] = out.get();
  return out;
}

namespace {
bool HasField(const Node& node) {
  detail::CheckStack();
  const auto in = [](const NodePtr& part) { return part && HasField(*part); };
  return node.kind == Node::Kind::Field || std::ranges::any_of(node.parts, in) || in(node.lower) || in(node.upper) || in(node.known) || in(node.valid_for) || in(node.condition) ||
         (node.along && (in(node.along->size) || std::ranges::any_of(node.along->peers, in)));
}
}  // namespace

WrittenOut::Names TablesOf(const Pattern& pattern, const std::vector<NodePtr>& arguments) {
  WrittenOut::Names tables;
  for (std::size_t i = 0; i < pattern.parameters.size(); ++i)
    if (pattern.parameters[i].table) tables[pattern.parameters[i].name] = (arguments[i] ? arguments[i] : pattern.parameters[i].value)->text;
  return tables;
}

Table WriteTable(const Table& use, const std::vector<NodePtr>& arguments, Uses& uses) {
  const auto& pattern = *use.pattern;
  const auto& body = pattern.body;
  auto tables = TablesOf(pattern, arguments);
  tables[pattern.name] = use.name;  // In its definitions the table can look into itself.
  bool defining = false;  // Whether this is a definition, which is about the rows of the table that is made, and not about those of its source.
  const auto argument = [&](const Node& parameter, WrittenOut& out) {
    const auto& given = *arguments[static_cast<std::size_t>(pattern.Find(parameter.text) - pattern.parameters.data())];
    if (defining && HasField(given))
      Refuse(out.Moved(parameter.place), "'" + parameter.text + "' is made from columns of the source here, and a definition knows only those of its own table", "make a column of it first, as in `amount = " + parameter.text + "`, and write that");
    auto value = out.Given(given);
    value->bracketed = true;
    return value;
  };
  WrittenOut out(uses, {std::make_shared<const std::string>(pattern.name), use.pattern_place}, MostLevels(), true, argument, &tables);
  const auto copy = [&](const NodePtr& node) { return node ? out.Body(*node) : nullptr; };
  const auto source = tables.find(body.source);
  Table made{.name = use.name, .place = use.place, .kind = body.kind, .source = source == tables.end() ? body.source : source->second,
             .source_place = out.Moved(body.source_place), .where = copy(body.where), .hindsight = body.hindsight, .pattern = use.pattern,
             .pattern_place = use.pattern_place, .use = out.use(), .file = use.file};
  for (const auto& key : body.keys) made.keys.push_back({key.name, out.Moved(key.place), key.time, copy(key.value)});
  const auto names = [&](const std::vector<std::pair<std::string, Place>>& from) {
    std::vector<std::pair<std::string, Place>> moved;
    for (const auto& [name, place] : from) moved.emplace_back(name, out.Moved(place));
    return moved;
  };
  for (const auto& line : body.lines) {
    detail::ChargePlanWork();
    auto& written = made.lines.emplace_back(Line{line.kind, out.Moved(line.place), line.name, copy(line.value), line.all, names(line.names), {}, line.hindsight});
    for (const auto& [key, down] : line.keys) written.keys.emplace_back(copy(key), down);
  }
  defining = true;
  for (const auto& [name, place, measure, value] : body.definitions) made.definitions.push_back({name, out.Moved(place), measure, copy(value)});
  return made;
}

// If a function that is written out in the body has brought this place, then so did this use.
Place WrittenOut::Moved(Place place) {
  const auto [known, added] = moved_.try_emplace(place.use, static_cast<std::uint32_t>(uses_.size()));
  if (added) uses_.push_back({uses_[use_].function, uses_[use_].place, place.use});
  place.use = known->second;
  return place;
}

namespace {
constexpr const char* kOtherTables = "a row looks into other tables by itself: `quotes[id]` by a key, or `last(quotes of sym through ts)` by a time";

struct Token {
  enum class Kind : uint8_t { Name, Int, Decimal, Float, Text, Moment, Sign, End };
  Kind kind;
  std::string_view text;
  Place place;
};
using Tokens = std::vector<Token>;

bool Letter(char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; }
bool Digit(char c) { return c >= '0' && c <= '9'; }

// The tokens of one line, without its comment.
class Lexer {
 public:
  Lexer(std::string_view line, std::size_t number) : line_(line), place_{number, 1} {}

  Tokens All() {
    Tokens tokens;
    while (at_ < line_.size()) {
      if (line_[at_] == ' ' || (line_[at_] == '\r' && at_ + 1 == line_.size())) Move(1);
      else if (line_.substr(at_, 2) == "--") break;
      else tokens.push_back(Next());
    }
    return tokens;
  }

 private:
  char At(std::size_t ahead) const { return at_ + ahead < line_.size() ? line_[at_ + ahead] : '\0'; }
  void Move(std::size_t bytes) {
    for (; bytes; --bytes, ++at_) place_.column += (line_[at_] & 0xC0) != 0x80;
  }
  Place Here() const { return {place_.line, place_.column, 1}; }
  Token Take(Token::Kind kind, std::size_t bytes) {
    Token token{kind, line_.substr(at_, bytes), place_};
    Move(bytes);
    token.place.length = place_.column - token.place.column;
    return token;
  }
  // Whether digits stand where the pattern has a d, and else the same signs.
  bool Looks(std::string_view pattern, std::size_t from = 0) const {
    for (std::size_t i = 0; i < pattern.size(); ++i)
      if (pattern[i] == 'd' ? !Digit(At(from + i)) : At(from + i) != pattern[i]) return false;
    return true;
  }

  Token Next() {
    const char c = At(0);
    if (Letter(c)) {
      std::size_t n = 1;
      while (Letter(At(n)) || Digit(At(n))) ++n;
      return Take(Token::Kind::Name, n);
    }
    if (Digit(c)) return Number();
    if (c == '"') return Text();
    constexpr std::array<std::string_view, 4> pairs{"==", "!=", "<=", ">="};
    if (words::Has(pairs, line_.substr(at_, 2))) return Take(Token::Kind::Sign, 2);
    if (std::string_view("-+*/^()[],.:=<>?").find(c) != std::string_view::npos) return Take(Token::Kind::Sign, 1);
    if (c == '\t') Refuse(Here(), "a tab", "indent with spaces");
    if (static_cast<unsigned char>(c) < 32 || c == 127) Refuse(Here(), "a control character, number " + std::to_string(static_cast<int>(c)));
    std::size_t n = 1;
    while ((At(n) & 0xC0) == 0x80) ++n;
    const std::string sign(line_.substr(at_, n));
    Refuse(Here(), "unexpected character '" + sign + "'",
           c == '\'' ? "a text stands in double quotes" : c == '`' ? "names need no quotes" : c == ';' ? "a line ends without a mark" :
           c == '#' ? "a comment begins with `--`" : c == '%' ? "write `mod(a, b)`" : "");
  }

  Token Number() {
    // A day, a moment or a time of day.
    if (Looks("dddd-dd-dd") || Looks("dd:dd")) {
      std::size_t n = 0;
      while (Digit(At(n)) || Letter(At(n)) || (At(n) && std::string_view("-+:.").find(At(n)) != std::string_view::npos)) ++n;
      return Take(Token::Kind::Moment, n);
    }
    std::size_t n = 1;
    while (Digit(At(n)) || At(n) == '_') ++n;
    auto kind = Token::Kind::Int;
    if (At(n) == '.' && Digit(At(n + 1))) {
      kind = Token::Kind::Decimal;
      for (++n; Digit(At(n));) ++n;
    }
    if (At(n) == 'e' || At(n) == 'E') {
      const std::size_t sign = At(n + 1) == '-' || At(n + 1) == '+';
      if (Digit(At(n + 1 + sign))) {
        kind = Token::Kind::Float;
        for (n += 1 + sign; Digit(At(n));) ++n;
      }
    }
    return Take(kind, n);
  }

  Token Text() {
    std::size_t n = 1;
    while (At(n) != '"') {
      if (at_ + n >= line_.size()) Refuse(Here(), "this text does not end on its line", "inside a text write \\\" for a quotation mark");
      if (At(n) == '\\') {
        const char escaped = At(n + 1);
        if (escaped != '"' && escaped != '\\' && escaped != 'n') {
          Move(n);
          Refuse(Here(), "a text can have \\\", \\\\ and \\n after a backslash", "write \\\\ for a backslash");
        }
        ++n;
      }
      ++n;
    }
    return Take(Token::Kind::Text, n + 1);
  }

  const std::string_view line_;
  std::size_t at_ = 0;
  Place place_;
};

struct LogicalLine {
  bool belongs = false;  // To the declaration above.
  Tokens tokens;
};

// `first` is the number of its first line.
std::vector<LogicalLine> SplitLines(std::string_view text, std::size_t first = 1) {
  std::vector<LogicalLine> lines;
  auto number = first - 1;
  while (true) {
    const auto end = text.find('\n');
    auto tokens = Lexer(text.substr(0, end), ++number).All();
    if (!tokens.empty()) {
      const auto indent = tokens.front().place.column - 1;
      if (indent == 1) Refuse(tokens.front().place, "a line of a table is indented by two spaces");
      if (indent >= 4 && !lines.empty()) std::ranges::move(tokens, std::back_inserter(lines.back().tokens));
      else lines.push_back({indent > 0, std::move(tokens)});
    }
    if (end == text.npos) return lines;
    text.remove_prefix(end + 1);
  }
}

// The text without its quotes.
std::string Unquote(std::string_view text) {
  std::string out;
  for (std::size_t i = 1; i + 1 < text.size(); ++i) {
    if (text[i] != '\\') out += text[i];
    else out += text[++i] == 'n' ? '\n' : text[i];
  }
  return out;
}

// A function of the program. Its body has the functions that it uses written out, and names nothing but parameters and constants.
struct Function {
  Place place;
  std::vector<std::string> parameters;
  NodePtr body;
};

// What the lines above have given a name.
struct Declared {
  Seen tables, constants;
  std::map<std::string, std::shared_ptr<const Function>, std::less<>> functions;
  std::map<std::string, Place, std::less<>> all_functions;  // Also those further down.
  std::map<std::string, std::shared_ptr<const Pattern>, std::less<>> patterns;  // The tables with parameters.
  std::string defining;  // The function whose body is being read, or empty, and
  std::vector<std::string> parameters;  // its own.
  Uses& uses;
  std::size_t file = 0;  // The number of the file that this is, or 0 for the program itself.
  std::set<std::string, std::less<>> own;  // What it declares itself.
  std::map<std::string, std::string, std::less<>> taken;  // What it takes from other files, with their names.
};

// One logical line.
class Parser {
 public:
  // `most_levels` is how deep a tree can be on this thread.
  Parser(Tokens tokens, Declared& declared, std::size_t most_levels)
      : tokens_(std::move(tokens)), declared_(declared), tables_(declared.tables), most_levels_(most_levels) {
    const auto last = tokens_.back();
    tokens_.push_back({Token::Kind::End, {}, {last.place.line, last.place.column + last.place.length}});
  }

  const Token& token(std::size_t ahead = 0) const { return tokens_[std::min(at_ + ahead, tokens_.size() - 1)]; }
  Place place() const { return token().place; }
  bool Sees(words::Word word, std::size_t ahead = 0) const {
    const auto& t = token(ahead);
    return (t.kind == Token::Kind::Name || t.kind == Token::Kind::Sign) && t.text == word.text;
  }
  bool Take(words::Word word) {
    if (!Sees(word)) return false;
    ++at_;
    return true;
  }
  void Skip() { ++at_; }
  void Need(words::Word word, const std::string& hint = {}) {
    if (!Take(word)) Fail("expected '" + std::string(word.text) + "', found " + Found(), hint);
  }
  std::string Found() const { return token().kind == Token::Kind::End ? "the end of the line" : "'" + std::string(token().text) + "'"; }

  // For somebody who knows another language, `hint` gives way to what they have to write here.
  [[noreturn]] void Fail(const std::string& message, std::string hint = {}) const {
    const auto word = token().text;
    if (word == "null" || word == "None" || word == "NULL") hint = "write `missing`";
    else if (word == "=" ) hint = "compare with `==`";
    else if (word == "join" || token(1).text == "join") hint = kOtherTables;
    else if (word == "if" || word == "case" || word == "CASE" || word == "when" || word == "WHEN") hint = "write `a if price > 2 else b`";
    else if (word == "over") hint = "write `sum(size within sym)` or `sum(history of size)`";
    else if (word == ">" && at_ && tokens_[at_ - 1].text == "<") hint = "unequal is `!=`";
    else if (word == "otherwise") hint = "write brackets around the values that it is for, as in `through (a otherwise b)`";
    else if (word == "desc" || word == "asc" || word == "descending" || word == "ascending" || word == "DESC" || word == "ASC") hint = "write `sort by size down`, or without `down` for upward";
    Refuse(place(), message, hint);
  }
  void End() const {
    if (Sees("where") && at_ > 0) {
      const bool rows = at_ == rows_end_;
      Fail("unexpected 'where'", rows ? "give the rows a name to choose from them, as in `quotes of sym as q through ts where q.price > 1`"
                                 : tokens_[at_ - 1].text == ")" ? "a condition for a function stands inside of its brackets, as in `max(price where size > 1)`"
                                                                : "write `price if size > 1 else missing` for this value alone, or `where size > 1` as a line of its own for the whole row");
    }
    if (Sees(",") && at_ == rows_end_) Fail("unexpected ','", "several series stand in brackets, as in `quotes of (sym, venue) through ts`. A column that is none stands behind `where`, as in `quotes of sym as q through ts where q.venue == venue`");
    if (token().kind != Token::Kind::End) Fail("unexpected " + Found());
  }

  bool SeesName(std::size_t ahead = 0) const { return token(ahead).kind == Token::Kind::Name && !words::Has(words::kReserved, token(ahead).text); }
  std::pair<std::string, Place> Name(const std::string& what = "a name") {
    if (!SeesName()) {
      if (token().kind == Token::Kind::Name)
        Fail("'" + std::string(token().text) + "' is a word of the language and cannot be " + what, "choose another name");
      Fail("expected " + what + ", found " + Found());
    }
    const auto& t = tokens_[at_++];
    return {std::string(t.text), t.place};
  }
  std::vector<std::pair<std::string, Place>> Names(const std::string& what) {
    std::vector names{Name(what)};
    while (Take(",")) names.push_back(Name(what));
    return names;
  }
  // The name of a table above.
  [[noreturn]] static void NeedsName(const std::string& pattern, Place place) {
    NotYet(place, "a table with parameters that has no name of its own here", "write a line such as `table made = " + pattern + "(…)` above, and `made` here");
  }
  std::pair<std::string, Place> TableName() {
    auto name = Name("a table");
    if (declared_.patterns.contains(name.first)) NeedsName(name.first, name.second);
    if (!tables_.contains(name.first))
      Refuse(name.second, "there is no table '" + name.first + "' above", "a table can only be made from tables above it");
    if (Sees("(")) Fail("unexpected '('", "'" + name.first + "' is a table and has no parameters");
    name.first = tables_.find(name.first)->second;
    return name;
  }

  // An expression, from the weakest binding to the strongest. Most values pass through all of these functions, and inside of brackets again.
  // So each keeps its frame small, and leaves the work to another function if there is any.
  NodePtr Expression() {
    const auto begin = at_;
    auto value = Either();
    return Sees("if") ? Choice(std::move(value), begin) : std::move(value);
  }

  QUIXOTE_OWN_FRAME NodePtr Choice(NodePtr value, std::size_t begin) {
    auto node = Make(Node::Kind::If, place());
    node.first = begin;
    ++at_;
    node.parts.push_back(Either());
    node.parts.push_back(std::move(value));
    Need("else", "without another value write `else missing`");
    const Inside inside(*this);
    const auto other = at_;
    auto no = Expression();
    if (no->kind == Node::Kind::Otherwise && !no->bracketed) {
      const auto before = Written(begin, other);
      const auto* const left = no->parts[0].get();
      no->readings = {{{node.parts[1].get(), left}, "(" + before + " " + Written(other, no->sign) + ") " + Written(no->sign, at_)},
                      {{left}, before + " (" + Written(other, at_) + ")"}};
    }
    node.parts.push_back(std::move(no));
    return Finish(std::move(node));
  }

  NodePtr Sum() {
    auto value = Product();
    while (Sees("+") || Sees("-")) value = Operator(std::move(value), &Parser::Product);
    return value;
  }

  // A number, or a name before `rows` or `of`.
  bool SeesSize(std::size_t ahead) const {
    const auto kind = token(ahead).kind;
    return kind == Token::Kind::Int || kind == Token::Kind::Decimal || (SeesName(ahead) && (Sees("rows", ahead + 1) || Sees("row", ahead + 1) || Sees("of", ahead + 1)));
  }
  NodePtr Size() {
    if (token().kind != Token::Kind::Name) return Primary();
    auto node = Make(Node::Kind::Name, place(), token().text);
    ++at_;
    return Finish(std::move(node));
  }

 private:
  // The parser calls itself for each value inside of another one, also for those that are no level of the tree, such as a
  // pair of brackets. Every way back to itself goes through one of these.
  class Inside {
   public:
    explicit Inside(Parser& parser) : parser_(parser) {
      detail::CheckStack();
      if (++parser.nested_ > kMostNested) TooDeep(parser.place(), kMostNested);
    }
    ~Inside() { --parser_.nested_; }
    Inside(const Inside&) = delete;
    Inside& operator=(const Inside&) = delete;

   private:
    Parser& parser_;
  };
  Node Make(Node::Kind kind, Place place, std::string_view text = {}) const { return Node{.kind = kind, .place = place, .text = std::string(text), .first = at_, .sign = at_}; }
  // The same with what stands on its left, up to the token of this place.
  Node Behind(NodePtr left, Node::Kind kind, std::string_view text = {}) const {
    auto node = Make(kind, place(), text);
    node.first = left->first;
    node.parts.push_back(std::move(left));
    return node;
  }
  // What the program has from one token up to another.
  std::string Written(std::size_t from, std::size_t to) const {
    std::string out;
    for (auto i = from; i < to; ++i) out += (i > from ? Gap(i) : "") + std::string(tokens_[i].text);
    return out;
  }
  // The space before a token, as a line of the program has it.
  std::string Gap(std::size_t i) const {
    const auto &before = tokens_[i - 1].place, &after = tokens_[i].place;
    return before.line < after.line ? " " : std::string(after.column - before.column - before.length, ' ');
  }

  NodePtr Finish(Node node) const { return WithDepth(std::move(node), most_levels_); }

  QUIXOTE_OWN_FRAME NodePtr Operator(NodePtr left, NodePtr (Parser::*right)(), Node::Kind kind = Node::Kind::Arithmetic) {
    auto node = Behind(std::move(left), kind, kind == Node::Kind::Arithmetic ? token().text : "");
    ++at_;
    node.parts.push_back((this->*right)());
    return Finish(std::move(node));
  }

  NodePtr Either() {
    auto value = Both();
    while (Sees("or")) value = Operator(std::move(value), &Parser::Both, Node::Kind::Or);
    return value;
  }

  NodePtr Both() {
    auto value = Negation();
    while (Sees("and")) value = Operator(std::move(value), &Parser::Negation, Node::Kind::And);
    return value;
  }

  NodePtr Negation() { return Sees("not") ? Negated() : Filled(); }

  QUIXOTE_OWN_FRAME NodePtr Negated() {
    const Inside inside(*this);
    auto node = Make(Node::Kind::Not, place());
    const auto first = ++at_;
    auto value = Negation();
    if (value->kind == Node::Kind::Otherwise && !value->bracketed) {
      const auto* const left = value->parts[0].get();
      value->readings = {{{left}, "(not " + Written(first, value->sign) + ") " + Written(value->sign, at_)}, {{left}, "not (" + Written(first, at_) + ")"}};
    }
    node.parts.push_back(std::move(value));
    return Finish(std::move(node));
  }

  // `x otherwise y` takes what stands beside it, up to a word such as `and` or `if`, a comma or a bracket. But a sum, a product,
  // a minus sign or a `not` beside it can be read in two ways, and both fit by their types. So they need brackets.
  NodePtr Filled() {
    const auto first = at_;
    auto value = Comparison();
    return Sees("otherwise") ? Filling(std::move(value), first) : std::move(value);
  }

  QUIXOTE_OWN_FRAME NodePtr Filling(NodePtr value, std::size_t first) {
    while (Sees("otherwise")) {
      auto node = Behind(std::move(value), Node::Kind::Otherwise);
      const auto word = at_, second = ++at_;
      node.parts.push_back(Sees("not") ? Negation() : Comparison());
      const auto *const left = node.parts[0].get(), *const other = node.parts[1].get();
      auto after = Written(second, at_);
      if (Open(*other)) {
        const auto* inner = other;
        while (inner->kind == Node::Kind::Arithmetic && Open(*inner->parts[0])) inner = inner->parts[0].get();
        after = "(" + after + ")";
        node.readings.push_back({{left}, Written(first, second) + " " + after});
        if (inner->kind == Node::Kind::Arithmetic) node.readings.push_back({{left}, "(" + Written(first, inner->sign) + ") " + Written(inner->sign, at_)});
      }
      if (Open(*left)) {
        const auto* last = left;
        while (Open(*last)) last = last->parts.back().get();
        node.readings = {{{left}, "(" + Written(first, word) + ") otherwise " + after},
                         {{last}, Written(first, last->first) + Gap(last->first) + "(" + Written(last->first, second) + " " + after + ")"}};
      }
      value = Finish(std::move(node));
    }
    return value;
  }

  // Whether this is a sum, a product, a minus sign or a `not` without brackets. A negative number is one value.
  static bool Open(const Node& node) {
    if (node.bracketed) return false;
    if (node.kind == Node::Kind::Minus) {
      const auto of = node.parts[0]->kind;
      return of != Node::Kind::Int && of != Node::Kind::Decimal && of != Node::Kind::Float;
    }
    return node.kind == Node::Kind::Arithmetic || node.kind == Node::Kind::Not;
  }

  NodePtr Comparison() {
    auto value = Sum();
    return token().kind == Token::Kind::Name || token().kind == Token::Kind::Sign ? Compared(std::move(value)) : std::move(value);
  }

  QUIXOTE_OWN_FRAME NodePtr Compared(NodePtr value) {
    constexpr std::array<std::string_view, 6> comparisons{"==", "!=", "<", "<=", ">", ">="};
    const auto compares = [&] { return token().kind == Token::Kind::Sign && words::Has(comparisons, token().text); };
    if (compares()) return [&]() QUIXOTE_OWN_FRAME -> NodePtr {
      auto node = Behind(std::move(value), Node::Kind::Compare, token().text);
      ++at_;
      node.parts.push_back(Sum());
      if (compares()) Refuse(place(), "comparisons cannot be chained", "write `a < b and b < c`, or `b from a before c`");
      return Finish(std::move(node));
    }();
    if (Sees("same") && Sees("as", 1)) return [&]() QUIXOTE_OWN_FRAME -> NodePtr {
      auto node = Behind(std::move(value), Node::Kind::Same);
      at_ += 2;
      node.parts.push_back(Sum());
      return Finish(std::move(node));
    }();
    if (Sees("is")) return [&]() QUIXOTE_OWN_FRAME -> NodePtr {
      auto node = Behind(std::move(value), Sees("missing", 1) ? Node::Kind::IsMissing : Node::Kind::IsPresent);
      ++at_;
      if (!Take("missing") && !Take("present")) NotAsked(*node.parts[0]);
      return Finish(std::move(node));
    }();
    if (Sees("from") || Sees("after") || Sees("before") || Sees("through")) return [&]() QUIXOTE_OWN_FRAME -> NodePtr {
      auto node = Behind(std::move(value), Node::Kind::Between);
      if (Sees("from") || Sees("after")) {
        node.lower_word = Sees("from") ? "from" : "after";
        ++at_;
        node.parts.push_back(Sum());
      }
      if (Sees("before") || Sees("through")) {
        node.upper_word = Sees("before") ? "before" : "through";
        ++at_;
        node.parts.push_back(Sum());
      }
      return Finish(std::move(node));
    }();
    std::optional<Node> negated;
    if (Sees("not") && (Sees("in", 1) || Sees("like", 1))) {
      negated = Make(Node::Kind::Not, place());
      negated->first = value->first;
      ++at_;
    }
    if (Sees("in")) {
      value = [&]() QUIXOTE_OWN_FRAME -> NodePtr {
        auto node = Behind(std::move(value), Node::Kind::In);
        ++at_;
        if (!Sees("("))
          Fail("`in` compares with a list of values, such as `(1, 2)`", "`exists(quotes as q where q.size == size)` asks whether another table has it");
        const Inside inside(*this);
        ++at_;
        do node.parts.push_back(Expression());
        while (Take(","));
        Need(")");
        return Finish(std::move(node));
      }();
    } else if (Sees("like")) {
      value = [&]() QUIXOTE_OWN_FRAME -> NodePtr {
        auto node = Behind(std::move(value), Node::Kind::Like);
        ++at_;
        node.parts.push_back(Sum());
        return Finish(std::move(node));
      }();
    } else if (Sees("=")) {
      Fail("'=' defines a name");
    }
    if (!negated) return value;
    negated->parts.push_back(std::move(value));
    return Finish(std::move(*negated));
  }

  // What to write instead of `is null`, `is not true` or `is 3`, which SQL and Python have. The next token is behind the `is`.
  [[noreturn]] void NotAsked(const Node& value) {
    const auto start = place();
    const bool no = Take("not");
    const std::string x = value.kind == Node::Kind::Name ? value.text : "x";
    std::string word(token().kind == Token::Kind::Name ? token().text : "");
    std::ranges::transform(word, word.begin(), [](char c) { return c >= 'A' && c <= 'Z' ? static_cast<char>(c + 32) : c; });
    std::string hint = "to compare values write `" + x + (no ? " !=" : " ==") + " …`";
    if (word == "missing" || word == "null" || word == "none" || word == "present")
      hint = "write `" + x + " is " + ((word == "present") == no ? "missing`" : "present`");
    else if (word == "true" || word == "false")  // Missing is neither: it is not true, and not false.
      hint = "write `" + ((word == "true") == no ? "not " + x : x) + "`, or `" +
             (word == "true" ? (no ? "not (" + x + " otherwise false)" : x + " otherwise false") : (no ? x + " otherwise true" : "not (" + x + " otherwise true)")) + "` if it can be missing";
    else if (word == "nan") hint = "NaN is a value and not missing, and it is larger than all others: write `" + x + (no ? " <= " : " > ") + "1e999`";
    else if (token().kind == Token::Kind::End) hint = "write `" + x + " is missing` or `" + x + " is present`";
    Refuse(start, "after `is` stands `missing` or `present`", hint);
  }

  NodePtr Product() {
    auto value = Unary();
    while (Sees("*") || Sees("/")) value = Operator(std::move(value), &Parser::Unary);
    return value;
  }

  NodePtr Unary() {
    if (Sees("-")) return Minus();
    auto value = Postfix();
    return Sees("^") ? Power(std::move(value)) : std::move(value);
  }

  // Stronger than a minus before it, and from the right: 2 ^ 3 ^ 2 is 2 ^ 9.
  QUIXOTE_OWN_FRAME NodePtr Power(NodePtr base) {
    const Inside inside(*this);
    return Operator(std::move(base), &Parser::Unary);
  }

  QUIXOTE_OWN_FRAME NodePtr Minus() {
    const Inside inside(*this);
    auto node = Make(Node::Kind::Minus, place());
    ++at_;
    node.parts.push_back(Unary());
    return Finish(std::move(node));
  }

  NodePtr Postfix() {
    auto value = Primary();
    while (Take(".")) value = OfRow(std::move(value));
    return value;
  }

  QUIXOTE_OWN_FRAME NodePtr OfRow(NodePtr row) {
    auto node = Behind(std::move(row), Node::Kind::Column);
    std::tie(node.text, node.place) = Name("a column");
    if (!Sees("(")) return Finish(std::move(node));
    if (!Sees("where", 1)) Fail("unexpected '('", "behind the name of a measure stands only a condition, as in `near.vwap(where near.price > 10)`");
    at_ += 2;
    node.condition = Expression();
    Need(")");
    return Finish(std::move(node));
  }

  NodePtr Primary() {
    const Inside inside(*this);
    if (!Sees("(")) return Plain();
    const auto opened = at_++;
    auto value = Expression();
    Need(")");
    value->first = opened;
    value->bracketed = true;
    return value;
  }

  QUIXOTE_OWN_FRAME NodePtr Plain() {
    const auto& t = token();
    if ((t.kind == Token::Kind::Int || t.kind == Token::Kind::Decimal) && token(1).kind == Token::Kind::Name && words::Has(words::kUnits, token(1).text)) return Length();
    const auto literal = [&](Node::Kind kind, std::string text) {
      auto node = Make(kind, t.place, text);
      ++at_;
      return Finish(std::move(node));
    };
    const std::string word(t.text);
    const auto number = [&](Node::Kind kind) {
      auto digits = word;
      std::erase(digits, '_');
      return literal(kind, std::move(digits));
    };
    if (t.kind == Token::Kind::Int) return number(Node::Kind::Int);
    if (t.kind == Token::Kind::Decimal) return number(Node::Kind::Decimal);
    if (t.kind == Token::Kind::Float) return number(Node::Kind::Float);
    if (t.kind == Token::Kind::Text) return literal(Node::Kind::Text, Unquote(t.text));
    if (t.kind == Token::Kind::Moment) return Moment();
    if (Sees("true") || Sees("false")) return literal(Node::Kind::Bool, word);
    if (Sees("missing")) return literal(Node::Kind::Missing, word);
    if (SeesName()) {
      if (SeesWindow()) NotYet(t.place, "a window that does not stand at the beginning of a function", "write it there, as in `mean(last 20 rows of price)`");
      if (tables_.contains(t.text) && (Sees("of", 1) || Sees("as", 1) || Sees("[", 1))) return RowsOf();
      // `volume(where size > 1)` can only be a measure, also of a table that this text does not know.
      if (Sees("(", 1) && declared_.all_functions.contains(t.text) && !Sees("where", 2)) return OwnCall();
      if (declared_.patterns.contains(t.text) && ((Sees("(", 1) && !Sees("where", 2)) || Sees("[", 1) || Sees("of", 1) || Sees("as", 1))) NeedsName(word, t.place);
      if (Sees("(", 1)) return Call();
      if ((Sees("[", 1) || Sees("of", 1)) && std::ranges::find(declared_.parameters, t.text) != declared_.parameters.end())
        Refuse(t.place, "'" + word + "' is a parameter, and a function takes values and no tables", "look into the table where the function is used, as in `" + declared_.defining + "(last(quotes of sym through ts).price)`");
      if (Sees("[", 1) || Sees("of", 1))
        Refuse(t.place, "there is no table '" + word + "' above", "a table can only look into tables above it");
      auto node = Make(Node::Kind::Name, t.place, word);
      ++at_;
      return Finish(std::move(node));
    }
    const bool rows = Sees("within") || (at_ > 0 && tokens_[at_ - 1].text == "of");
    Fail("expected a value, found " + Found(), Sees("this") ? "`this` stands after `of`, or in `this within k`"
                                               : rows ? "`this` is the rows themselves, as in `count(history of this where size > 1)` or `count(this within sym)`" : "");
  }

  // Two digits, or so many.
  static int64_t Digits(std::string_view text, std::size_t from, std::size_t count = 2) {
    int64_t number = 0;
    std::from_chars(text.data() + from, text.data() + from + count, number);
    return number;
  }

  // A day such as `2026-03-02`, a time of day such as `09:30`, or a moment such as `2026-03-02T09:30Z`.
  QUIXOTE_OWN_FRAME NodePtr Moment() {
    const auto start = place();
    const std::string_view text = token().text;
    const auto wrong = [&](const std::string& what) { Refuse(start, "'" + std::string(text) + "' is no " + what, "write for example `2026-03-02`, `09:30`, `09:30:00.250` or `2026-03-02T14:30:00Z`"); };
    const auto looks = [&](std::string_view pattern, std::size_t from) {
      if (text.size() < from + pattern.size()) return false;
      for (std::size_t i = 0; i < pattern.size(); ++i)
        if (pattern[i] == 'd' ? !Digit(text[from + i]) : text[from + i] != pattern[i]) return false;
      return true;
    };
    const auto made = [&](Node::Kind kind, int64_t number) {
      auto node = Make(kind, start, std::to_string(number));
      ++at_;
      return Finish(std::move(node));
    };
    std::size_t at = 0;
    const bool dated = looks("dddd-dd-dd", 0);
    int64_t days = 0;
    if (dated) {
      const auto year = Digits(text, 0, 4), month = Digits(text, 5), day = Digits(text, 8);
      const auto last = month == 2 ? (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) ? 29 : 28) : month == 4 || month == 6 || month == 9 || month == 11 ? 30 : 31;
      if (!year || !month || month > 12 || !day || day > last) wrong("day of the calendar");
      days = detail::DaysFromCivil(year, static_cast<int>(month), static_cast<int>(day));
      if (text.size() == 10) return made(Node::Kind::Date, days);
      if (text[10] != 'T') wrong("day, and no moment");
      at = 11;
    }
    if (!looks("dd:dd", at)) wrong("time of day");
    const auto hour = Digits(text, at), minute = Digits(text, at + 3);
    at += 5;
    int64_t second = 0, rest = 0;
    if (looks(":dd", at)) {
      second = Digits(text, at + 1);
      at += 3;
      if (looks(".d", at)) {
        int64_t worth = 100'000'000;
        for (++at; at < text.size() && Digit(text[at]); ++at, worth /= 10) {
          if (!worth && text[at] != '0') Refuse(start, "a time has whole nanoseconds, and this one more than 9 digits after the point");
          rest += (text[at] - '0') * worth;
        }
      }
    }
    if (hour > 23 || minute > 59 || second > 59) wrong("time of day");
    const int64_t time = (hour * 3600 + minute * 60 + second) * 1'000'000'000 + rest;
    if (!dated) {
      if (at != text.size()) wrong("time of day");
      return made(Node::Kind::TimeOfDay, time);
    }
    int64_t ahead = 0;
    if (at == text.size()) Refuse(start, "this names no moment without its time zone", "write `Z` behind it if it is UTC, or its distance from it, as in `" + std::string(text) + "-05:00`");
    if (looks("+dd:dd", at) || looks("-dd:dd", at)) {
      ahead = (Digits(text, at + 1) * 60 + Digits(text, at + 4)) * (text[at] == '-' ? -60 : 60);
      if (Digits(text, at + 1) > 23 || Digits(text, at + 4) > 59) wrong("moment");
      at += 6;
    } else if (text[at] == 'Z') {
      ++at;
    }
    if (at != text.size()) wrong("moment");
    const auto moment = detail::Int128{days * 86'400 - ahead} * 1'000'000'000 + time;  // The first day that has a moment begins before the first one.
    if (moment != static_cast<int64_t>(moment)) Refuse(start, "this moment does not fit", "an instant lies in the years 1677 to 2262");
    return made(Node::Kind::Instant, static_cast<int64_t>(moment));
  }

  // A number of days or months, such as `1 day` or `2 weeks`. These are no lengths of time.
  QUIXOTE_OWN_FRAME NodePtr Period() {
    static const std::map<std::string_view, std::pair<int64_t, int64_t>> units{{"day", {0, 1}}, {"week", {0, 7}}, {"month", {1, 0}}, {"quarter", {3, 0}}, {"year", {12, 0}}};
    const auto start = place();
    auto unit = token(1).text;
    if (unit.ends_with('s')) unit.remove_suffix(1);
    const auto [months, days] = units.at(unit);
    if (token().kind != Token::Kind::Int) Refuse(start, "days, weeks, months, quarters and years are counted in whole numbers", "a length of time can have a fraction, as in `1.5 h`");
    std::string digits(token().text);
    std::erase(digits, '_');
    int64_t count = 0;
    const auto [end, error] = std::from_chars(digits.data(), digits.data() + digits.size(), count);
    if (error != std::errc{} || count > 1'000'000) Refuse(start, "no two dates are so far apart", "the calendar has the years 1 to 9999");
    auto node = Make(Node::Kind::Period, start, std::to_string(count * months) + " " + std::to_string(count * days));
    at_ += 2;
    return Finish(std::move(node));
  }

  // A length of time, such as `5 min` or `1.5 s`.
  QUIXOTE_OWN_FRAME NodePtr Length() {
    static const std::map<std::string_view, int64_t> units{{"ns", 1}, {"us", 1'000}, {"ms", 1'000'000}, {"s", 1'000'000'000}, {"min", 60'000'000'000}, {"h", 3'600'000'000'000}};
    const auto start = place();
    const auto text = token().text;
    const auto unit = units.find(token(1).text);
    if (unit == units.end()) return Period();
    // All digits as one whole number, in units that are smaller by a power of ten.
    std::string digits(text);
    std::erase(digits, '_');
    const auto point = std::min(digits.find('.'), digits.size());
    if (point < digits.size()) digits.erase(digits.find_last_not_of('0') + 1);
    detail::Int128 many = 0;
    bool fits = true;
    for (const char c : digits)
      if (c != '.') fits = fits && !__builtin_mul_overflow(many, detail::Int128{10}, &many) && !__builtin_add_overflow(many, detail::Int128{c - '0'}, &many);
    fits = fits && !__builtin_mul_overflow(many, detail::Int128{unit->second}, &many);
    for (auto behind = digits.size() - std::min(point + 1, digits.size()); fits && behind > 0; --behind) {
      if (many % 10) Refuse(start, "a length of time is a whole number of nanoseconds");
      many /= 10;
    }
    if (!fits || many > std::numeric_limits<int64_t>::max()) Refuse(start, "this length of time does not fit", "the longest one has about 292 years");
    const auto total = static_cast<int64_t>(many);
    auto node = Make(Node::Kind::Duration, start, std::to_string(total));
    at_ += 2;
    return Finish(std::move(node));
  }

  QUIXOTE_OWN_FRAME NodePtr RowsOf() {
    auto node = Make(Node::Kind::Rows, place(), tables_.find(token().text)->second);
    ++at_;
    const bool key = Take("[");
    if (key) node.kind = Node::Kind::ByKey;
    else if (!Sees("as")) Need("of");
    if (!key && Sees("as")) {
      // All rows of the table.
    } else if (key || Take("(")) {
      do node.parts.push_back(Expression());
      while (Take(","));
      Need(key ? words::Word("]") : words::Word(")"));
    } else {
      node.parts.push_back(Postfix());
    }
    if (key && Sees("as")) Refuse(place(), "this is one row", "give it a name with `let`");
    if (Take("as")) node.alias = Name("a name for the row").first;
    const auto valid = place();
    if (Take("valid")) {
      const std::string example = "write for example `" + node.text + " of sym valid from ts - 5 min through ts`";
      if (key) Refuse(valid, "`valid` is for many rows, and this is one", "a row that is found by its key has no other one before it");
      if (!Sees("from") && !Sees("after")) Refuse(valid, "`valid` stands before the beginning of a time: it adds the row that was valid then", example);
      node.valid = true;
    }
    if (Sees("from") || Sees("after")) {
      node.from = Sees("from");
      ++at_;
      node.lower = Sum();
    }
    if (Sees("through") || Sees("before")) {
      node.through = Sees("through");
      ++at_;
      node.upper = Sum();
    } else if (!node.lower && Take("at")) {
      node.at = true;
      node.upper = Sum();
    }
    const auto limit = [&] {
      if (node.valid_for || !Sees("for") || !Sees("up", 1)) return;
      if (!node.valid) Refuse(place(), "`for up to` says how long a row is valid", "write `valid` before `from`");
      at_ += 2;
      Need("to");
      node.valid_for = Size();
    };
    limit();
    if (Sees("known") && Sees("by", 1)) {
      at_ += 2;
      node.known = Sum();
      limit();
    }
    if (!node.alias.empty() && Take("where")) node.condition = Either();
    if (node.alias.empty()) rows_end_ = at_;
    if (!key && Sees("last")) NotYet(place(), "`last` after rows");
    return Finish(std::move(node));
  }

  // Whether these words are a window here, and not names.
  bool SeesWindow() const {
    if (Sees("history")) return Sees("of", 1);
    return ((Sees("last") || Sees("next")) && SeesSize(1)) || (Sees("last") && Sees("up", 1));
  }

  // `last 20 rows of`, `last 5 min of`, `next 3 rows of` or `history of`, or null if something else stands here.
  QUIXOTE_OWN_FRAME std::unique_ptr<Along> Window() {
    if (!SeesWindow()) return {};
    using Way = Along::Way;
    const auto start = place();
    auto way = Take("history") ? Way::History : Take("next") ? Way::Next : Way::Last;
    NodePtr size;
    bool rows = false;
    if (way != Way::History) {
      if (way == Way::Last) ++at_;
      const std::string example = way == Way::Next ? "`next 20 rows of price` or `next 10 min of price`" : "`last 20 rows of price` or `last 10 min of price`";
      if (Take("up")) {
        Need("to");
        way = Way::LastUpTo;
      }
      if (!SeesSize(0) || ((Sees("rows") || Sees("row")) && Sees("of", 1))) Fail("expected a number of rows or a length of time, found " + Found(), "write for example " + example);
      const bool number = token().kind != Token::Kind::Name;
      size = Size();
      rows = Take("rows") || Take("row");
      if (!rows && number && size->kind != Node::Kind::Duration) Fail("expected 'rows', found " + Found(), "write for example " + example);
      if (!rows && way == Way::LastUpTo) Refuse(size->place, "`up to` is for a number of rows", "a length of time takes what is there: leave out `up to`");
    }
    Need("of", rows ? "write for example `count(last 20 rows of this)`, where `this` is the rows themselves" : "");
    return std::make_unique<Along>(Along{way, start, std::move(size), rows, {}});
  }

  // A use of a function of the program.
  QUIXOTE_OWN_FRAME NodePtr OwnCall() {
    const auto first = at_;
    const auto [name, at] = Name();
    const auto shown = "`" + name + "`";
    const auto found = declared_.functions.find(name);
    if (found == declared_.functions.end()) {
      if (name == declared_.defining) Refuse(at, shown + " uses itself", "a function is written out where it is used, so it can only use functions above it");
      Refuse(at, "the function " + shown + " stands further down, in " + LineOf(declared_.all_functions.at(name), at), "move it above its first use");
    }
    const auto& function = *found->second;
    ++at_;
    const auto taken = [&] { return shown + " is a function of the program and takes values"; };
    std::vector<NodePtr> arguments;
    if (SeesWindow()) Refuse(place(), taken(), "write the window in its body, or around one value, as in `" + name + "(mean(last 20 rows of price))`");
    if (!Sees(")")) {
      do {
        if (SeesName() && Sees(":", 1)) Refuse(place(), "the values of " + shown + " have no names here", "write them in the order of its parameters: " + Written(function));
        arguments.push_back(Expression());
      } while (Take(","));
    }
    if (Sees("where") || Sees("within")) Refuse(place(), taken(), "write the `" + std::string(token().text) + "` in its body");
    Need(")");
    if (arguments.size() != function.parameters.size())
      Refuse(at, shown + " takes " + Count(function.parameters.size()) + ", and this gives " + (arguments.empty() ? "none" : std::to_string(arguments.size())),
             LineOf(function.place, at) + " defines " + Written(function));
    const auto argument = [&](const Node& parameter, WrittenOut& out) {
      const auto place = std::ranges::find(function.parameters, parameter.text) - function.parameters.begin();
      auto value = out.Given(*arguments[static_cast<std::size_t>(place)]);
      value->bracketed = true;
      return value;
    };
    auto node = WrittenOut(declared_.uses, {std::make_shared<const std::string>(name), at}, most_levels_, false, argument).Body(*function.body);
    node->first = node->sign = first;
    node->bracketed = true;
    return node;
  }
  static std::string Count(std::size_t values) { return values == 1 ? "one value" : std::to_string(values) + " values"; }

 public:
  // Such as `vwap(p, s)`, with the backquotes.
  static std::string Written(const std::string& name, const std::vector<std::string>& parameters) {
    std::string out = "`" + name + "(";
    for (std::size_t i = 0; i < parameters.size(); ++i) out += (i ? ", " : "") + parameters[i];
    return out + ")`";
  }

 private:
  std::string Written(const Function& function) const {
    for (const auto& [name, other] : declared_.functions)
      if (other.get() == &function) return Written(name, function.parameters);
    return {};
  }

  QUIXOTE_OWN_FRAME NodePtr Call() {
    auto node = Make(Node::Kind::Call, place(), token().text);
    at_ += 2;
    // By itself it is the name of a column.
    const auto distinct = [&] { return Sees("distinct") && !Sees(")", 1) && !Sees(",", 1) && !Sees("where", 1) && !Sees("within", 1); };
    if (distinct()) {
      if (node.text != "count") NotYet(place(), "`distinct` in `" + node.text + "`", "make a table with one row for each value first, such as `each group of trades by size`");
      node.distinct = true;
      ++at_;
    }
    if (!Sees(")") && !Sees("where")) {
      node.along = Window();
      if (node.along && distinct()) Refuse(place(), "`distinct` stands in front of the window", "write for example `count(distinct last 20 rows of venue)`");
      // `this` is the rows themselves.
      if (!Sees("this") || !(node.along || Sees("within", 1)) || !Take("this")) {
        do {
          if (SeesName() && Sees(":", 1)) NotYet(place(), "the option `" + std::string(token().text) + ":`");
          node.parts.push_back(Expression());
          if (Sees("down")) NotYet(place(), "`down` in a function");
          if (Sees(",") && node.parts[0]->kind == Node::Kind::Rows)
            Fail("expected ')', found ','", "several series stand in parentheses, as in `quotes of (sym, venue) through ts`");
        } while (Take(","));
      }
      if (Sees("within")) {
        if (node.along) Refuse(place(), "a function has a window or `within`, and not both");
        node.along = std::make_unique<Along>(Along{Along::Way::Within, place(), {}, false, {}});
        ++at_;
        if (Take("(")) {
          do node.along->peers.push_back(Expression());
          while (Take(","));
          Need(")");
        } else if (!Take("all")) {
          node.along->peers.push_back(Postfix());
        }
      }
    }
    if (Take("where")) node.condition = Expression();
    Need(")");
    return Finish(std::move(node));
  }

  Tokens tokens_;
  Declared& declared_;
  const Seen& tables_;
  const std::size_t most_levels_;
  std::size_t at_ = 0, nested_ = 0;
  std::size_t rows_end_ = 0;  // Behind the last rows of another table that have no name.
};

TypeName ParseType(Parser& in) {
  const auto [name, place] = in.Name("a type");
  TypeName type{name, place};
  if (name == "decimal") {
    const std::string hint = "write for example `decimal(9, 2)`: up to 9 digits, and 2 of them after the point";
    const auto number = [&](int least, int most) {
      const auto text = in.token().text;
      int value = -1;
      if (in.token().kind == Token::Kind::Int) std::from_chars(text.data(), text.data() + text.size(), value);
      if (value < least || value > most) in.Fail("expected a number from " + std::to_string(least) + " to " + std::to_string(most) + ", found " + in.Found(), hint);
      in.Skip();
      return value;
    };
    in.Need("(", hint);
    type.precision = number(1, 38);
    in.Need(",", hint);
    type.scale = number(0, type.precision);
    in.Need(")", hint);
  } else if (name == "date" && in.Take("in")) {
    type.zone_place = in.place();
    if (in.token().kind != Token::Kind::Text) in.Fail("expected a time zone, found " + in.Found(), "write for example `date in \"America/New_York\"`");
    type.zone = Unquote(in.token().text);
    in.Skip();
  } else if (in.Sees("(") || in.Sees("in")) {
    NotYet(place, "the type `" + name + " " + std::string(in.token().text) + "…`");
  }
  type.optional = in.Take("?");
  return type;
}

struct RoleWord {
  words::Word word;
  Role role;
};
constexpr std::array<RoleWord, 3> kRoleWords{{{"key", Role::Key}, {"series", Role::Series}, {"time", Role::Time}}};

// Such as `define paid = price * size` or `measure volume = sum(size)`, at the end of an input or a table.
void ParseDefinition(Parser& in, std::vector<Definition>& definitions) {
  const bool measure = in.Sees("measure");
  in.Skip();
  auto [name, place] = in.Name(measure ? "a measure" : "a definition");
  const std::string example = measure ? "write for example `measure volume = sum(size)`" : "write for example `define paid = price * size`";
  if (in.Sees("(")) Refuse(in.place(), std::string("a ") + (measure ? "measure" : "definition") + " has no parameters", "a calculation with parameters is a `function` in the first column");
  in.Need("=", example);
  auto body = in.Expression();
  definitions.push_back({std::move(name), place, measure, std::move(body)});
}

void ParseInputLine(Parser& in, Input& input, Declared& declared) {
  const auto start = in.place();
  if (!in.Sees(":", 1) && (in.Sees("define") || in.Sees("measure"))) return ParseDefinition(in, input.definitions);
  if (!input.definitions.empty()) Refuse(start, "this line comes too late", "an input has its columns first, and then `define` and `measure`");
  const auto sees = [&](const RoleWord& r) { return in.Sees(r.word); };
  const auto role = std::ranges::find_if(kRoleWords, sees);
  // A word of the language is a name here if a colon follows.
  const bool has_role = role != kRoleWords.end() && !in.Sees(":", 1);
  if (has_role) {
    const std::string word(role->word.text);
    in.Take(role->word);
    if (in.SeesName(1) && (in.Sees("order") || std::ranges::any_of(kRoleWords, sees)))
      Refuse(in.place(), "a line gives one role", "write the second one on a line of its own below, such as `" + std::string(in.token().text) + " " +
                                                       std::string(in.token(1).text) + "`");
    // Without a type it is about columns above.
    if (!in.Sees(":", 1)) {
      for (const auto& [name, place] : in.Names("a column")) {
        const auto column = input.places.find(name);
        if (in.Sees(":")) Refuse(in.place(), "a line with a type is about one column", "give the columns their types first, and then write `" + word + " " + name + ", …`");
        if (column == input.places.end())
          Refuse(place, "there is no column '" + name + "' above", "write its type, as in `" + word + " " + name + " : text`, or the line below the column");
        input.roles.push_back({role->role, column->second, place});
      }
      return;
    }
  } else if (!in.Sees(":", 1) && in.Take("known")) {
    if (input.known) Refuse(start, "an input says once when its rows are known");
    input.known = in.Expression();
    return;
  } else if (!in.Sees(":", 1) && in.Sees("order")) {
    NotYet(start, "`" + std::string(in.token().text) + "` in an input");
  }
  auto [name, place] = in.Name("a column");
  if (!input.places.emplace(name, input.columns.size()).second) Refuse(place, "the column '" + name + "' is defined twice");
  in.Need(":", "a column of an input has a type, such as `price : float`");
  if (has_role) input.roles.push_back({role->role, input.columns.size(), place});
  input.columns.push_back({name, place, ParseType(in)});
  if (in.Sees("down")) NotYet(in.place(), "`down`");
}

void ParseTableLine(Parser& in, Table& table, Declared& declared) {
  const auto start = in.place();
  Line line{.kind = Line::Kind::Equation, .place = start};
  if (!in.Sees("=", 1) && !in.Sees(":", 1) && in.Take("hindsight")) {
    line.hindsight = true;
    if ((in.Sees("let") || in.Sees("define") || in.Sees("measure")) && !in.Sees("=", 1)) Refuse(start, "a `" + std::string(in.token().text) + "` is not in the result, so it needs no mark", "mark the columns that use it");
  }
  const bool plain = !in.Sees("=", 1) && !in.Sees(":", 1);
  if (plain && (in.Sees("define") || in.Sees("measure"))) return ParseDefinition(in, table.definitions);
  if (!table.definitions.empty()) Refuse(start, "this line comes too late", "`define` and `measure` stand at the end of a table");
  if (plain && in.Sees("known")) NotYet(start, "`known` in a table");
  if (in.Take("where")) {
    line.kind = Line::Kind::Where;
    line.value = in.Expression();
  } else if (plain && in.Take("let")) {
    line.kind = Line::Kind::Let;
    std::tie(line.name, line.place) = in.Name();
    in.Need("=");
    if (in.Sees("this")) NotYet(in.place(), "`this`");
    line.value = in.Expression();
  } else if (plain && in.Take("keep")) {
    line.kind = Line::Kind::Keep;
    if (in.Sees("only") && in.SeesName(1)) {
      in.Skip();
      line.kind = Line::Kind::Only;
    } else {
      line.all = in.Take("all");
    }
    if (!line.all || in.Take("except")) line.names = in.Names("a column");
  } else if (plain && in.Take("having")) {
    line.kind = Line::Kind::Having;
    line.value = in.Expression();
  } else if (plain && in.Sees("sort") && in.Sees("by", 1)) {
    in.Skip(), in.Skip();
    line.kind = Line::Kind::Sort;
    do {
      auto key = in.Expression();
      line.keys.emplace_back(std::move(key), in.Take("down"));
    } while (in.Take(","));
  } else if (plain && in.Sees("first") && in.SeesSize(1)) {
    in.Skip();
    line.kind = Line::Kind::First;
    line.value = in.Size();
    if (!in.Take("rows") && !in.Take("row")) in.Fail("expected 'rows', found " + in.Found(), "write for example `first 5 rows` or `first 5 rows for each sym`");
    if (in.Take("for")) {
      in.Need("each");
      line.names = in.Names("a column");
    }
  } else {
    const auto word = in.token().text;
    static const std::map<std::string_view, const char*> others{
        {"order", "for the order of the result write `sort by size`"}, {"sort", "write `sort by size`"}, {"group", "groups stand in the first line of a table: `table t: each group of trades by sym`"},
        {"limit", "for the first rows write `first 5 rows`"}, {"select", "write a line for each column, such as `paid = price * size`, or `keep price, size`"},
        {"drop", "write `keep all except size`"}, {"filter", "write `where size > 1`"}};
    if (const auto other = others.find(word); plain && other != others.end() && (word != "order" || in.Sees("by", 1))) Refuse(start, "a table has no line `" + std::string(word) + "`", other->second);
    const bool role = (words::Has(words::kRoles, word) || words::Has(words::kRolesLater, word)) && (word != "time" || in.SeesName(1));
    if (plain && (role || words::Has(words::kLinesLater, word))) NotYet(start, "a line with `" + std::string(in.token().text) + "`");
    std::tie(line.name, line.place) = in.Name("a column");
    if (in.Sees(":")) NotYet(in.place(), "a type in a table");
    if (!in.Take("=")) in.Fail("expected '=' after '" + line.name + "', found " + in.Found(), "a line of a table is `name = value`");
    line.value = in.Expression();
  }
  if (line.kind > Line::Kind::Where && line.hindsight) Refuse(start, "only a column can have this mark", "if the rows of a table depend on later data, the whole table does: `hindsight table " + table.name + "`");
  if (const auto before = table.lines.empty() ? Line::Kind::Let : table.lines.back().kind; before > Line::Kind::Where) {
    if (line.kind < before) Refuse(start, "this line comes too late", "a table has its columns first, then `having`, `sort by`, `first`, `keep only`");
    if (line.kind == before && line.kind != Line::Kind::Having) Refuse(start, "a table has this line only once");
  }
  table.lines.push_back(std::move(line));
}

void ParseHeader(Parser& in, Table& table) {
  if (in.Take("one")) {
    table.kind = Table::Kind::OneGroup;
    in.Need("group");
  } else {
    if (!in.Take("each"))
      in.Fail("expected 'each' or 'one', found " + in.Found(),
              "a table says first what one row of it is: `each row of trades`, `each group of trades by sym` or `one group of trades`");
    if (in.Sees("pair")) NotYet(in.place(), "a table of pairs");
    if (in.Take("group")) table.kind = Table::Kind::Groups;
    else in.Need("row");
  }
  in.Need("of");
  std::tie(table.source, table.source_place) = in.TableName();
  if (in.Sees("or")) NotYet(in.place(), "a table made from several tables");
  // Behind a comma can also be a name for points in time: `each row of trades, t from ts before ts + 1 h every 5 min`.
  if (in.Sees("and") || (in.Sees(",") && !(in.SeesName(1) && in.Sees("from", 2)))) Refuse(in.place(), "a table goes along the rows of one table", kOtherTables);
  if (in.Sees("as")) Refuse(in.place(), "the table keeps its name here", "its columns need none: `price` and `" + table.source + ".price` are the same");
  if (table.kind == Table::Kind::Groups) {
    in.Need("by");
    do {
      GroupKey key;
      key.time = in.SeesName(1) && in.Take("time");
      std::tie(key.name, key.place) = in.Name("a group key");
      if (in.Sees("(")) in.Fail("a group key that is calculated has a name", "write `by sym, start = floor(ts, 5 min)`");
      if (in.Take("=")) key.value = in.Expression();
      table.keys.push_back(std::move(key));
    } while (in.Take(","));
    if (in.Sees("split")) NotYet(in.place(), "`split when`");
  }
  if (in.Sees(",")) NotYet(in.place(), "a table with a row for each point in time");
  if (in.Take("where")) table.where = in.Expression();
}
}  // namespace

namespace {
// Gives each name in the body of a function its one meaning. So nothing at the place of a use can change it.
class Body {
 public:
  Body(const std::string& name, const std::vector<std::string>& parameters, const Declared& declared)
      : name_(name), parameters_(parameters), declared_(declared), used_(parameters.size()) {}
  // What stands nowhere in the body, or nothing.
  std::optional<std::size_t> Resolve(Node& node) {
    Names(node);
    const auto unused = std::ranges::find(used_, false);
    return unused == used_.end() ? std::nullopt : std::optional<std::size_t>(unused - used_.begin());
  }

 private:
  void Names(Node& node) {
    detail::CheckStack();
    if (node.kind == Node::Kind::Name) {
      if (const auto parameter = std::ranges::find(parameters_, node.text); parameter != parameters_.end()) {
        node.kind = Node::Kind::Parameter;
        used_[static_cast<std::size_t>(parameter - parameters_.begin())] = true;
      } else if (const auto constant = declared_.constants.find(node.text); constant != declared_.constants.end()) {
        node.kind = Node::Kind::Constant;
        node.text = constant->second;
      } else {
        Refuse(node.place, "there is no '" + node.text + "' in the function `" + name_ + "`",
               declared_.tables.contains(node.text) ? "a function gets its values from where it is used: make them parameters"
                                                    : "it knows its own parameters and the values for the whole program above it. Make '" + node.text + "' a parameter");
      }
    }
    if (node.kind == Node::Kind::Rows || node.kind == Node::Kind::ByKey)
      Refuse(node.place, "the function `" + name_ + "` cannot look into the table '" + node.text + "'", "a function gets its values from where it is used: make them parameters");
    for (const auto& part : node.parts) Names(*part);
    for (const auto* part : {&node.upper, &node.lower, &node.known, &node.valid_for, &node.condition})
      if (*part) Names(**part);
    if (!node.along) return;
    if (node.along->size) Names(*node.along->size);
    for (const auto& peer : node.along->peers) Names(*peer);
  }

  const std::string& name_;
  const std::vector<std::string>& parameters_;
  const Declared& declared_;
  std::vector<bool> used_;
};

bool OfTheLanguage(std::string_view function) { return words::Has(words::kFunctions, function) || words::Has(words::kFunctionsLater, function); }

// A line such as `function vwap(p, s) = sum(p * s) / sum(s)`, behind its name.
Function ParseFunction(Parser& in, const std::string& name, Place place, Declared& declared) {
  if (OfTheLanguage(name)) Refuse(place, "the language has a function `" + name + "`", "choose another name");
  const std::string example = "write for example `function change(x) = x - prior(x)`";
  Function out{place, {}, {}};
  in.Need("(", example);
  if (in.Sees(")")) Refuse(in.place(), "`" + name + "` has no parameters", "a value for the whole program is a `let`, as in `let " + name + " = 3`");
  do {
    const auto [parameter, at] = in.Name("a parameter");
    if (std::ranges::find(out.parameters, parameter) != out.parameters.end()) Refuse(at, "there are two parameters '" + parameter + "'", "choose another name for one of them");
    if (declared.constants.contains(parameter)) Refuse(at, "'" + parameter + "' has a value above", "choose another name for the parameter");
    if (in.Sees(":") || in.Sees("=")) Refuse(in.place(), "a parameter of a function has only a name", "its type and its value come from where the function is used");
    out.parameters.push_back(parameter);
  } while (in.Take(","));
  in.Need(")", example);
  in.Need("=", example);
  declared.defining = name;
  declared.parameters = out.parameters;
  out.body = in.Expression();
  declared.defining.clear();
  declared.parameters.clear();
  if (const auto unused = Body(name, out.parameters, declared).Resolve(*out.body))
    Refuse(place, "the function `" + name + "` does not use its parameter '" + out.parameters[*unused] + "'", "leave it out, or write it into the body");
  NeedSettled(*out.body, name);
  return out;
}

// Behind the name of a table with parameters, up to the colon. As long as its text is read, the parameters count as tables.
Pattern ParsePattern(Parser& in, const std::string& name, Place place, Declared& declared) {
  // It is used like a function, so `count(…)` could mean either.
  if (OfTheLanguage(name)) Refuse(place, "the language has a function `" + name + "`", "choose another name");
  const std::string example = "write for example `table bars(T, width): each group of T by sym, start = floor(ts, width)`";
  detail::ChargePlanWork(declared.tables.size() + declared.constants.size());
  Pattern out{.name = NameIn(declared.file, name), .place = place, .file = declared.file, .tables = declared.tables, .constants = declared.constants};
  in.Need("(", example);
  if (in.Sees(")")) Refuse(in.place(), "`" + name + "` has no parameters", "a table without any has no brackets: `table " + name + ": …`");
  do {
    const auto [parameter, at] = in.Name("a parameter");
    if (parameter == name || out.Find(parameter)) Refuse(at, "'" + parameter + "' is there twice", "choose another name for one of them");
    if (declared.constants.contains(parameter)) Refuse(at, "'" + parameter + "' has a value above", "choose another name for the parameter");
    if (declared.tables.contains(parameter) || declared.patterns.contains(parameter)) Refuse(at, "there is a table '" + parameter + "' above", "choose another name for the parameter");
    if (declared.functions.contains(parameter)) Refuse(at, "there is a function '" + parameter + "' above", "choose another name for the parameter");
    if (in.Sees(":")) Refuse(in.place(), "a parameter of a table has no type", "what it is comes from where the table is made");
    Pattern::Parameter made{parameter, at};
    if (in.Take("=")) made.value = in.Expression();
    else if (!out.parameters.empty() && out.parameters.back().value) Refuse(at, "'" + parameter + "' has no default, and one before it has", "put those with a default last");
    declared.tables.emplace(parameter, parameter);
    out.parameters.push_back(std::move(made));
  } while (in.Take(","));
  in.Need(")", example);
  return out;
}

template <class Visit>
void ForEachNode(Node& node, const Node* above, const Visit& visit) {
  detail::CheckStack();
  visit(node, above);
  for (const auto& part : node.parts) ForEachNode(*part, &node, visit);
  for (const auto* bound : {&node.lower, &node.upper, &node.known, &node.valid_for, &node.condition, &node.over})
    if (*bound) ForEachNode(**bound, &node, visit);
  if (!node.along) return;
  if (node.along->size) ForEachNode(*node.along->size, &node, visit);
  for (const auto& peer : node.along->peers) ForEachNode(*peer, &node, visit);
}

// Once its last line is there: what each parameter stands for, and which names whoever reads it sees.
void FinishPattern(Pattern& out) {
  auto& body = out.body;
  const auto own = Shown(out.name);
  const auto stands = [&](const std::string& text) { return const_cast<Pattern::Parameter*>(out.Find(text)); };
  std::map<const Pattern::Parameter*, std::pair<Place, bool>> found;  // Where it stands first, and whether for a table.
  const auto use = [&](Pattern::Parameter& parameter, Place place, bool table) {
    const auto [at, added] = found.try_emplace(&parameter, place, table);
    if (!added && at->second.second != table)
      Refuse(place, "'" + parameter.name + "' stands for a " + (table ? "table" : "value") + " here, and for a " + (table ? "value" : "table") + " in " + LineOf(at->second.first, place), "use two parameters");
    parameter.table = table;
  };
  const auto new_name = [&](const std::string& name, Place place) {
    if (stands(name)) Refuse(place, "'" + name + "' is a parameter of `" + out.name + "`", "choose another name");
  };
  const auto columns = [&](const std::vector<std::pair<std::string, Place>>& names) {
    for (const auto& [name, place] : names)
      if (stands(name)) Refuse(place, "'" + name + "' is a parameter, and here stands the name of a column", "give its value a name first, as in `amount = " + name + "`, and write that");
  };
  if (auto* source = stands(body.source)) use(*source, body.source_place, true);
  const auto before_dot = [](const Node& node, const Node* above) { return above && above->kind == Node::Kind::Column && above->parts[0].get() == &node; };
  // `about` is the table whose current row the text is about.
  const auto settle = [&](const NodePtr& value, const std::string& about) {
    if (value) ForEachNode(*value, nullptr, [&](Node& node, const Node* above) {
      if (!node.alias.empty()) new_name(node.alias, node.place);
      if (node.kind == Node::Kind::Call && stands(node.text))
        Refuse(node.place, "'" + node.text + "' is a parameter and no function", stands(body.source) ? "for a measure of the table write `" + body.source + "." + node.text + "(where …)`" : "choose another name for the parameter");
      const bool rows = node.kind == Node::Kind::Rows || node.kind == Node::Kind::ByKey, name = node.kind == Node::Kind::Name;
      if (about == own) {  // A definition, in which the table has its own name.
        if (node.alias == about) Refuse(node.place, "'" + about + "' already means something here", "choose another name for the row");
        if (name && node.text == about && before_dot(node, above)) node.kind = Node::Kind::Source;
      }
      auto* parameter = rows || name ? stands(node.text) : nullptr;
      if (!parameter) return;
      const bool table = rows || before_dot(node, above);
      use(*parameter, node.place, table);
      if (name) node.kind = !table ? Node::Kind::Parameter : node.text == about ? Node::Kind::Source : Node::Kind::Table;
    });
  };
  for (const auto& key : body.keys) {
    if (stands(key.name)) Refuse(key.place, "'" + key.name + "' is a parameter, and a group key has a name of its own", "write for example `by group = " + key.name + "`");
    settle(key.value, body.source);
    out.columns.insert(key.name);
  }
  settle(body.where, body.source);
  for (const auto& line : body.lines) {
    if (line.kind == Line::Kind::Let || line.kind == Line::Kind::Equation) new_name(line.name, line.place);
    if (line.kind == Line::Kind::Equation) out.columns.insert(line.name);
    if (line.kind == Line::Kind::Keep && !line.all)
      for (const auto& [name, place] : line.names) out.columns.insert(name);
    columns(line.names);
    settle(line.value, body.source);
    for (const auto& [key, down] : line.keys) settle(key, body.source);
  }
  for (const auto& definition : body.definitions) {
    new_name(definition.name, definition.place);
    settle(definition.body, own);
    out.columns.insert(definition.name);
  }
  for (const auto& parameter : out.parameters)
    if (parameter.value) ForEachNode(*parameter.value, nullptr, [&](Node& node, const Node* above) {
      if (!node.alias.empty()) new_name(node.alias, node.place);
      const bool rows = node.kind == Node::Kind::Rows || node.kind == Node::Kind::ByKey, name = node.kind == Node::Kind::Name;
      auto* other = rows || name ? stands(node.text) : nullptr;
      if (!other) return;
      if (rows || before_dot(node, above)) {
        use(*other, node.place, true);
        if (name) node.kind = node.text == body.source ? Node::Kind::Source : Node::Kind::Table;
        return;
      }
      const auto* source = stands(body.source);
      Refuse(node.place, "'" + node.text + "' is a parameter, and the default of another one cannot use it", source ? "for the column of the table write `" + source->name + "." + node.text + "`" : "a default is a value or a column of the table");
    });
  for (const auto& parameter : out.parameters)
    if (parameter.table && parameter.value && parameter.value->kind == Node::Kind::Name)
      if (const auto table = out.tables.find(parameter.value->text); table != out.tables.end()) parameter.value->text = table->second;
  for (const auto& parameter : out.parameters)
    if (!found.contains(&parameter)) Refuse(parameter.place, "the table `" + out.name + "` does not use its parameter '" + parameter.name + "'", "leave it out, or write it into the table");
}

// Behind `table minutes =`.
void ParseUse(Parser& in, Table& table, const Declared& declared) {
  const auto [name, place] = in.Name("a table with parameters");
  const auto found = declared.patterns.find(name);
  if (found == declared.patterns.end()) {
    if (declared.tables.contains(name)) Refuse(place, "'" + name + "' is a table and has no parameters", "write `table " + table.name + ": each row of " + name + "`, and `keep all` below it");
    if (declared.functions.contains(name)) Refuse(place, "'" + name + "' is a function, and gives a value and no table", "a table is made as in `table minutes = bars(trades, 1 min)`");
    Refuse(place, "there is no table '" + name + "' with parameters above", "it is made as in `table bars(T, width): each group of T by sym, start = floor(ts, width)`");
  }
  const auto& pattern = *found->second;
  const auto shown = "`" + name + "`";
  std::string form = name + "(";
  for (const auto& parameter : pattern.parameters) form += (&parameter == &pattern.parameters.front() ? "" : ", ") + parameter.name;
  form = "write `" + form + ")`, with a table or a value for each";
  table.pattern = found->second;
  table.pattern_place = place;
  table.given.resize(pattern.parameters.size());
  in.Need("(", form);
  bool named = false;
  std::size_t next = 0;
  if (!in.Sees(")")) do {
    const auto at = in.place();
    auto which = next++;
    if (in.SeesName() && in.Sees(":", 1)) {
      named = true;
      const auto [parameter, here] = in.Name();
      in.Skip();
      const auto* known = pattern.Find(parameter);
      if (!known) Refuse(here, shown + " has no parameter '" + parameter + "'", form);
      which = static_cast<std::size_t>(known - pattern.parameters.data());
    } else if (named) {
      Refuse(at, "an argument without a name stands behind one that has a name", "write its name too, as in `width: 1 min`");
    }
    if (which >= pattern.parameters.size()) Refuse(at, shown + " has only " + std::to_string(pattern.parameters.size()) + (pattern.parameters.size() == 1 ? " parameter" : " parameters"), form);
    const auto& parameter = pattern.parameters[which];
    if (table.given[which]) Refuse(at, "'" + parameter.name + "' is given twice");
    table.given[which] = in.Expression();
  } while (in.Take(","));
  in.Need(")", form);
  for (std::size_t i = 0; i < table.given.size(); ++i) {
    const auto& parameter = pattern.parameters[i];
    const auto& value = table.given[i] ? table.given[i] : parameter.value;
    if (!value) Refuse(place, shown + " needs " + (parameter.table ? "a table" : "a value") + " for '" + parameter.name + "'", form);
    const auto at = table.given[i] ? value->place : place;
    // A default is one that the pattern sees, and has the name of that inside already.
    const auto& seen = table.given[i] ? declared.tables : pattern.tables;
    const auto known = value->kind == Node::Kind::Name ? seen.find(Shown(value->text)) : seen.end();
    if (parameter.table && table.given[i] && known != seen.end()) value->text = known->second;
    if (parameter.table && known == seen.end())
      Refuse(at, "'" + parameter.name + "' of " + shown + " stands for a table" + (value->kind == Node::Kind::Name ? ", and there is no table '" + value->text + "' above" : ""), "write the name of one that stands above");
    if (!parameter.table && value->kind == Node::Kind::Rows) Refuse(at, "these are rows of a table, and '" + parameter.name + "' of " + shown + " stands for a value", "give the table, and choose its rows in " + shown);
  }
}
}  // namespace

namespace {
constexpr std::string_view kUseForm = "write for example `use bars, vwap from \"library/bars.sancho\"`";

// A line such as `use bars, vwap from "library/bars.sancho"`, behind its first word.
struct Taken {
  std::vector<std::pair<std::string, Place>> names;
  std::string path;
  Place place;
};
Taken ParseTaken(Parser& in) {
  Taken out;
  out.names = in.Names("a name of the file");
  in.Need("from", std::string(kUseForm));
  out.place = in.place();
  if (in.token().kind != Token::Kind::Text) in.Fail("expected the name of a file, found " + in.Found(), std::string(kUseForm));
  out.path = Unquote(in.token().text);
  in.Skip();
  in.End();
  return out;
}

void NeedText(std::string_view text, const std::string& path) {
  if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size()))
    throw EngineError(ErrorCode::Invalid, "Sancho error" + (path.empty() ? ": the program" : ": the file " + path) + " is not UTF-8 text");
}
// Whether a line begins with this word. Few programs have such a line, and only those are read twice.
bool MayTake(std::string_view text) {
  return text.starts_with("use") || text.find("\nuse") != text.npos;
}

// Calls `take` with each such line of a file.
template <class Take>
void EachTaken(const std::string& path, std::string_view text, const Take& take) {
  if (!MayTake(text)) return;
  // Nobody knows yet where this one stands among the others.
  const Uses none;
  const Files alone{{{path}}, {}};
  const UsesScope scope(none, alone);
  Uses uses;
  Declared nothing{.uses = uses};
  for (auto& [belongs, tokens] : SplitLines(text)) {
    detail::ChargePlanWork();
    if (belongs || tokens.front().text != "use") continue;
    Parser in(std::move(tokens), nothing, MostLevels());
    in.Skip();
    take(ParseTaken(in));
  }
}

// Goes through the files from the program on. Each gets its place behind all that it uses.
class Gathering {
 public:
  Gathering(const std::map<std::string, std::string>& given, const std::function<void()>& check) : given_(given), check_(check) {}
  Files Run(std::string_view program) {
    Visit({}, program);
    return std::move(out_);
  }

 private:
  void Visit(const std::string& path, std::string_view text) {
    detail::CheckStack();
    if (check_) check_();
    NeedText(text, path);
    around_.push_back(path);
    EachTaken(path, text, [&](const Taken& taken) {
      if (seen_.contains(taken.path)) return;
      if (const auto at = std::ranges::find(around_, taken.path); at != around_.end() && !taken.path.empty()) {
        std::string way;
        for (auto next = at + 1; next != around_.end(); ++next) way += (way.empty() ? ", through " : " and ") + *next;
        Refuse(taken.place, "'" + taken.path + "' uses itself" + way, "put what both need into a file of its own");
      }
      const auto file = given_.find(taken.path);
      if (taken.path.empty() || file == given_.end()) {
        std::vector<std::string> names;
        for (const auto& [name, ignored] : given_) names.push_back("'" + name + "'");
        Refuse(taken.place, "there is no file '" + taken.path + "'", names.empty() ? "the caller gives the texts of all files with the program, as `files`" : "the caller has given " + List(names));
      }
      Visit(file->first, file->second);
    });
    around_.pop_back();
    seen_.insert(path);
    if (!out_.files.empty()) out_.whole += '\n';
    out_.files.push_back({path, line_, out_.whole.size(), text.size()});
    out_.whole += text;
    line_ += static_cast<std::size_t>(std::ranges::count(text, '\n')) + 1;
  }

  const std::map<std::string, std::string>& given_;
  const std::function<void()>& check_;
  Files out_;
  std::size_t line_ = 1;
  std::vector<std::string> around_;  // The files that are being read, from the program on.
  std::set<std::string, std::less<>> seen_;
};

// What a file declares goes to `program`, and its names to `declared`. `others` has those of the files before it.
void ParseFile(const Files::File& file, Declared& declared, const std::vector<std::unique_ptr<Declared>>& others, const Files& files, Program& program) {
  auto& [tables, constants, functions, all_functions, patterns, defining, parameters, all_uses, number, own, taken] = declared;
  const auto most_levels = MostLevels();
  enum class In : uint8_t { Nothing, Input, Table, Pattern, Made } inside = In::Nothing;
  std::optional<Pattern> pattern;  // The one whose lines are being read. Its names are those of tables as long as that lasts.
  const auto finish = [&] {
    if (!pattern) return;
    FinishPattern(*pattern);
    tables = pattern->tables;
    auto name = Shown(pattern->name);
    patterns.emplace(std::move(name), std::make_shared<const Pattern>(std::move(*pattern)));
    pattern.reset();
  };
  const auto need_free = [&](const std::string& name, Place place) {
    if (const auto from = taken.find(name); from != taken.end()) Refuse(place, "'" + name + "' comes from " + from->second + " already", "choose another name, or take that one in another file");
    if (tables.contains(name) || patterns.contains(name)) Refuse(place, "there is a table '" + name + "' above", "choose another name");
    if (constants.contains(name)) Refuse(place, "'" + name + "' has a value above", "choose another name");
    if (functions.contains(name)) Refuse(place, "there is a function '" + name + "' above", "choose another name");
  };
  const auto take = [&](const Taken& line) {
    const auto at = std::ranges::find(files.files, line.path, &Files::File::path) - files.files.begin();
    const auto& other = *others[static_cast<std::size_t>(at)];
    for (const auto& [name, place] : line.names) {
      if (!other.own.contains(name)) {
        if (const auto from = other.taken.find(name); from != other.taken.end())
          Refuse(place, "'" + name + "' is not from " + line.path + ", which takes it from " + from->second + " itself", "write `use " + name + " from \"" + from->second + "\"`");
        std::vector<std::string> names;
        for (const auto& has : other.own)
          if (has[0] != '_') names.push_back(has);
        Refuse(place, "there is no '" + name + "' in " + line.path, names.empty() ? "it declares nothing that others can use" : "it has " + List(names));
      }
      if (name[0] == '_') Refuse(place, "'" + name + "' stays inside of " + line.path, "a name that begins with `_` is only for the file that declares it");
      if (const auto twice = taken.find(name); twice != taken.end() && twice->second == line.path) Refuse(place, "'" + name + "' is taken from " + line.path + " twice", "leave one of them out");
      need_free(name, place);
      if (const auto found = other.tables.find(name); found != other.tables.end()) tables.insert(*found);
      if (const auto found = other.constants.find(name); found != other.constants.end()) constants.insert(*found);
      if (const auto found = other.functions.find(name); found != other.functions.end()) functions.insert(*found), all_functions.emplace(name, found->second->place);
      if (const auto found = other.patterns.find(name); found != other.patterns.end()) patterns.insert(*found);
      taken.emplace(name, line.path);
    }
  };
  auto lines = SplitLines(files.Text(file), file.first_line);
  for (const auto& [belongs, tokens] : lines)
    if (!belongs && tokens.size() > 2 && tokens[0].text == "function" && tokens[1].kind == Token::Kind::Name && !OfTheLanguage(tokens[1].text))
      all_functions.emplace(tokens[1].text, tokens[1].place);
  for (auto& [belongs, tokens] : lines) {
    detail::ChargePlanWork();
    Parser in(std::move(tokens), declared, most_levels);
    const auto start = in.place();
    if (belongs) {
      if (inside == In::Nothing) Refuse(start, "this line belongs to no table", "the first line of a declaration is not indented");
      if (inside == In::Made) Refuse(start, "'" + program.tables.back().name + "' has its lines in `" + program.tables.back().pattern->name + "`", "for more of them make a table below: `table more: each row of " + program.tables.back().name + "`, and `keep all`");
      if (inside == In::Input) ParseInputLine(in, program.inputs.back(), declared);
      else ParseTableLine(in, inside == In::Pattern ? pattern->body : program.tables.back(), declared);
    } else {
      finish();
      if (in.Take("use")) {
        take(ParseTaken(in));
        inside = In::Nothing;
        continue;
      }
      const bool hindsight = in.Take("hindsight");
      if (hindsight && !in.Sees("table")) in.Fail("expected 'table', found " + in.Found(), "`hindsight` in the first column marks a whole table");
      const bool let = in.Take("let"), parameter = !let && in.Take("parameter");
      const bool function = !let && !parameter && !hindsight && in.Take("function");
      const bool input = !let && !parameter && !function && in.Take("input");
      if (!let && !parameter && !function && !input && !in.Take("table"))
        in.Fail("expected 'input' or 'table', found " + in.Found(),
                in.Sees("=", 1) ? "the lines of a table are indented by two spaces"
                                : "a program is made of tables, such as `table t: each row of trades`, and indented lines below that give each row its values");
      if (parameter && number) Refuse(start, "a file that others use has no `parameter`: only the program that is run gets values", "make it a parameter of the function or of the table that needs it, and the program gives its own");
      auto [name, place] = in.Name();
      need_free(name, place);
      if (function) {
        auto made = ParseFunction(in, name, place, declared);
        in.End();
        functions.emplace(name, std::make_shared<const Function>(std::move(made)));
        own.insert(std::move(name));
        inside = In::Nothing;
        continue;
      }
      if (let || parameter) {
        Constant constant{.name = NameIn(number, name), .place = place, .file = number};
        if (parameter) {
          in.Need(":", "a parameter has a type, as in `parameter least : float = 0`");
          constant.type = ParseType(in);
        }
        if (let) in.Need("=");
        if (let || in.Take("=")) constant.value = in.Expression();
        constants.emplace(name, constant.name);
        program.constants.push_back(std::move(constant));
        own.insert(std::move(name));
        inside = In::Nothing;
        in.End();
        continue;
      }
      if (input) {
        program.inputs.push_back({.name = NameIn(number, name), .place = place, .file = number});
        inside = In::Input;
      } else {
        Table table{.name = NameIn(number, name), .place = place, .file = number};
        if (in.Take("=")) {
          if (hindsight) Refuse(start, "this mark stands where the table has its lines", "write `hindsight table " + std::string(in.token().text) + "(…): …`");
          ParseUse(in, table, declared);
          tables.emplace(name, table.name);
          program.tables.push_back(std::move(table));
          own.insert(std::move(name));
          inside = In::Made;
          in.End();
          continue;
        }
        if (in.Sees("(")) pattern = ParsePattern(in, name, place, declared);
        in.Need(":");
        table.hindsight = hindsight;
        ParseHeader(in, table);
        if (pattern) pattern->body = std::move(table);
        else program.tables.push_back(std::move(table));
        inside = pattern ? In::Pattern : In::Table;
      }
      own.insert(name);
      auto inner = NameIn(number, name);
      tables.emplace(std::move(name), std::move(inner));
    }
    in.End();
  }
  finish();
}
}  // namespace

Files Gather(std::string_view program, const std::map<std::string, std::string>& given, const std::function<void()>& check) { return Gathering(given, check).Run(program); }

std::vector<std::string> UsedFiles(std::string_view text) {
  std::vector<std::string> out;
  try {
    NeedText(text, {});
    EachTaken({}, text, [&](Taken taken) { out.push_back(std::move(taken.path)); });
  } catch (const EngineError&) {
  }
  return out;
}

Program Parse(const Files& files, Uses& uses) {
  Program program;
  uses.assign(1, {});
  std::vector<std::unique_ptr<Declared>> declared;
  program.seen.resize(files.files.size() + 1);
  for (const auto& file : files.files) {
    // The program itself is the last one, and its names stay as they are.
    const auto number = &file == &files.files.back() ? 0 : declared.size() + 1;
    if (!number) program.start.line = file.first_line;
    declared.push_back(std::make_unique<Declared>(Declared{.uses = uses, .file = number}));
    auto& names = *declared.back();
    ParseFile(file, names, declared, files, program);
    auto& seen = program.seen[number];
    seen = names.tables;
    seen.insert(names.constants.begin(), names.constants.end());
  }
  for (const auto& input : program.inputs)
    if (input.columns.empty()) Refuse(input.place, "the input '" + input.name + "' has no columns");
  // The result is a table of the program itself.
  if (!program.tables.empty() && !program.tables.back().file) return program;
  const auto& own = *declared.back();
  if (!own.patterns.empty()) Refuse(program.start, "the program makes no table", "write one with `" + own.patterns.begin()->first + "`, as in `table made = " + own.patterns.begin()->first + "(…)`");
  Refuse(program.start, "the program has no table", own.taken.empty() || own.tables.empty() ? "for example `table fills: each row of trades`" : "write one, such as `table result: each row of " + own.tables.begin()->first + "`");
}
}  // namespace quixote::sancho
