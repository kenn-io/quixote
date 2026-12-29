// SPDX-License-Identifier: MIT
#include "sancho/syntax.h"

#include <algorithm>
#include <array>
#include <functional>
#include <iterator>
#include <set>
#include <tuple>
#include <utility>

#include "plan_work.h"
#include "sancho/words.h"
#include "stack_guard.h"
#include "utf8_check.h"

namespace quixote::sancho {
std::string Message(Place place, const std::string& message, const std::string& hint) {
  return "Sancho error at line " + std::to_string(place.line) + ", column " + std::to_string(place.column) + ": " + message +
         (hint.empty() ? "" : "\n    " + hint);
}
void Refuse(Place place, const std::string& message, const std::string& hint, ErrorCode code) {
  throw EngineError(code, Message(place, message, hint));
}
void NotYet(Place place, const std::string& what, const std::string& hint) {
  Refuse(place, what + " is not supported yet", hint, ErrorCode::NotImplemented);
}

namespace {
constexpr std::size_t kMostLevels = 1000, kMostNested = 500;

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
  Token Take(Token::Kind kind, std::size_t bytes) {
    const Token token{kind, line_.substr(at_, bytes), place_};
    Move(bytes);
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
    if (c == '\t') Refuse(place_, "a tab", "indent with spaces");
    std::size_t n = 1;
    while ((At(n) & 0xC0) == 0x80) ++n;
    const std::string sign(line_.substr(at_, n));
    Refuse(place_, "unexpected character '" + sign + "'",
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
      if (at_ + n >= line_.size()) Refuse(place_, "this text does not end on its line", "inside a text write \\\" for a quotation mark");
      if (At(n) == '\\') {
        const char escaped = At(n + 1);
        if (escaped != '"' && escaped != '\\' && escaped != 'n') {
          Move(n);
          Refuse(place_, "a text can have \\\", \\\\ and \\n after a backslash", "write \\\\ for a backslash");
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

std::vector<LogicalLine> SplitLines(std::string_view text) {
  std::vector<LogicalLine> lines;
  std::size_t number = 0;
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

// One logical line.
class Parser {
 public:
  // `most_levels` is how deep a tree can be on this thread.
  Parser(Tokens tokens, const std::set<std::string, std::less<>>& tables, std::size_t most_levels)
      : tokens_(std::move(tokens)), tables_(tables), most_levels_(most_levels) {
    const auto last = tokens_.back();
    tokens_.push_back({Token::Kind::End, {}, {last.place.line, last.place.column + last.text.size()}});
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
  void Need(words::Word word, const std::string& hint = {}) {
    if (!Take(word)) Fail("expected '" + std::string(word.text) + "', found " + Found(), hint);
  }
  std::string Found() const { return token().kind == Token::Kind::End ? "the end of the line" : "'" + std::string(token().text) + "'"; }

  // For somebody who knows another language, `hint` gives way to what they have to write here.
  [[noreturn]] void Fail(const std::string& message, std::string hint = {}) const {
    const auto word = token().text;
    const auto next = token(1).text;
    if (word == "null" || word == "None" || word == "NULL") hint = "write `missing`";
    else if (word == "=" ) hint = "compare with `==`";
    else if (word == "join") hint = "a row looks into other tables by itself: `last(quotes of sym through ts)`";
    else if (word == "if" || word == "case" || word == "CASE" || word == "when" || word == "WHEN") hint = "write `a if price > 2 else b`";
    else if (word == "over") hint = "write `sum(size within sym)` or `sum(history of size)`";
    else if (word == "<" && next == ">") hint = "unequal is `!=`";
    else if (word == "desc" || word == "asc") hint = "write `sort by size down`, or without `down` for upward";
    Refuse(place(), message, hint);
  }
  void End() const {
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
  std::pair<std::string, Place> TableName() {
    auto name = Name("a table");
    if (!tables_.contains(name.first))
      Refuse(name.second, "there is no table '" + name.first + "' above", "a table can only be made from tables above it");
    if (Sees("(")) NotYet(name.second, "a table with parameters");
    return name;
  }

  // An expression, from the weakest binding to the strongest.
  NodePtr Expression() {
    auto value = Sum();
    constexpr std::array<std::string_view, 7> later{"if", "or", "and", "is", "in", "like", "same"};
    constexpr std::array<std::string_view, 6> comparisons{"==", "!=", "<", "<=", ">", ">="};
    if (Sees("=")) Fail("'=' defines a name");
    if (token().kind == Token::Kind::Name && words::Has(later, token().text)) NotYet(place(), "`" + std::string(token().text) + "`");
    if (token().kind == Token::Kind::Sign && words::Has(comparisons, token().text)) NotYet(place(), "a comparison");
    return value;
  }

  NodePtr Sum() {
    auto value = Product();
    while (Sees("+") || Sees("-")) value = Operator(std::move(value), &Parser::Product);
    return value;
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
  [[noreturn]] static void TooDeep(Place place, std::size_t most) {
    Refuse(place, "an expression is more than " + std::to_string(most) + " levels deep", "give a part of it a name with `let`");
  }

  static Node Make(Node::Kind kind, Place place, std::string_view text = {}) { return Node{.kind = kind, .place = place, .text = std::string(text)}; }
  NodePtr Finish(Node node) const {
    for (const auto& part : node.parts) node.depth = std::max(node.depth, part->depth + 1);
    if (node.upper) node.depth = std::max(node.depth, node.upper->depth + 1);
    if (node.depth > most_levels_) TooDeep(node.place, most_levels_);
    return std::make_unique<const Node>(std::move(node));
  }

  NodePtr Operator(NodePtr left, NodePtr (Parser::*right)()) {
    auto node = Make(Node::Kind::Arithmetic, place(), token().text);
    ++at_;
    node.parts.push_back(std::move(left));
    node.parts.push_back((this->*right)());
    return Finish(std::move(node));
  }

  NodePtr Product() {
    auto value = Unary();
    while (Sees("*")) value = Operator(std::move(value), &Parser::Unary);
    if (Sees("/")) NotYet(place(), "a division");
    return value;
  }

  NodePtr Unary() {
    if (Sees("-")) {
      const Inside inside(*this);
      auto node = Make(Node::Kind::Minus, place());
      ++at_;
      node.parts.push_back(Unary());
      return Finish(std::move(node));
    }
    auto value = Postfix();
    if (Sees("^")) NotYet(place(), "a power");
    if (Sees("otherwise")) NotYet(place(), "`otherwise`");
    return value;
  }

  NodePtr Postfix() {
    auto value = Primary();
    while (Take(".")) {
      auto [name, where] = Name("a column");
      auto node = Make(Node::Kind::Column, where, name);
      node.parts.push_back(std::move(value));
      value = Finish(std::move(node));
    }
    return value;
  }

  NodePtr Primary() {
    const Inside inside(*this);
    const auto& t = token();
    const auto literal = [&](Node::Kind kind, std::string text) {
      if (kind != Node::Kind::Bool && kind != Node::Kind::Text && token(1).kind == Token::Kind::Name && words::Has(words::kUnits, token(1).text))
        NotYet(t.place, "a length of time");
      ++at_;
      return Finish(Make(kind, t.place, text));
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
    if (t.kind == Token::Kind::Moment) NotYet(t.place, "a date or time that is written out");
    if (Sees("true") || Sees("false")) return literal(Node::Kind::Bool, word);
    if (Sees("missing") || Sees("not")) NotYet(t.place, "`" + word + "`");
    if (Take("(")) {
      auto value = Expression();
      Need(")");
      return value;
    }
    if (SeesName()) {
      const bool picks = Sees("last") || Sees("next") || Sees("history");
      if (picks && (token(1).kind == Token::Kind::Int || Sees("of", 1) || Sees("up", 1))) NotYet(t.place, "a window such as `" + word + " … of`");
      if (tables_.contains(t.text) && (Sees("of", 1) || Sees("as", 1) || Sees("[", 1))) return RowsOf();
      if (Sees("(", 1)) return Call();
      if (Sees("[", 1) || Sees("of", 1))
        Refuse(t.place, "there is no table '" + word + "' above", "a table can only look into tables above it");
      ++at_;
      return Finish(Make(Node::Kind::Name, t.place, word));
    }
    Fail("expected a value, found " + Found(), Sees("this") ? "`this` stands after `of`, or in `this within k`" : "");
  }

  static std::string Unquote(std::string_view text) {
    std::string out;
    for (std::size_t i = 1; i + 1 < text.size(); ++i) {
      if (text[i] != '\\') out += text[i];
      else out += text[++i] == 'n' ? '\n' : text[i];
    }
    return out;
  }

  NodePtr RowsOf() {
    auto node = Make(Node::Kind::Rows, place(), token().text);
    ++at_;
    if (Sees("[")) NotYet(place(), "a lookup by key, `" + node.text + "[…]`,");
    if (Sees("as")) NotYet(place(), "`" + node.text + " as …`");
    Need("of");
    if (Take("(")) {
      do node.parts.push_back(Expression());
      while (Take(","));
      Need(")");
    } else {
      node.parts.push_back(Postfix());
    }
    if (Sees("as")) NotYet(place(), "a name for the row");
    if (Sees("from") || Sees("after") || Sees("at")) NotYet(place(), "`" + std::string(token().text) + "`");
    if (Sees("through") || Sees("before")) {
      node.through = Sees("through");
      ++at_;
      node.upper = Sum();
    }
    if ((Sees("known") && Sees("by", 1)) || Sees("last")) NotYet(place(), "`" + std::string(token().text) + "` after rows");
    return Finish(std::move(node));
  }

  NodePtr Call() {
    auto node = Make(Node::Kind::Call, place(), token().text);
    at_ += 2;
    const auto option = [&] {
      if (Sees("where") || Sees("within") || (Sees("distinct") && !Sees(")", 1) && !Sees(",", 1)))
        NotYet(place(), "`" + std::string(token().text) + "` in a function");
      if (SeesName() && Sees(":", 1)) NotYet(place(), "the option `" + std::string(token().text) + ":`");
    };
    option();
    if (!Sees(")")) {
      do {
        option();
        node.parts.push_back(Expression());
        option();
        if (Sees("down")) NotYet(place(), "`down` in a function");
      } while (Take(","));
    }
    Need(")", Sees("through") || Sees("before") ? "several series stand in parentheses, as in `quotes of (sym, venue) through ts`" : "");
    return Finish(std::move(node));
  }

  Tokens tokens_;
  const std::set<std::string, std::less<>>& tables_;
  const std::size_t most_levels_;
  std::size_t at_ = 0, nested_ = 0;
};

TypeName ParseType(Parser& in) {
  const auto [name, place] = in.Name("a type");
  if (in.Sees("(") || in.Sees("in")) NotYet(place, "the type `" + name + " " + std::string(in.token().text) + "…`");
  return {name, place, in.Take("?")};
}

struct RoleWord {
  words::Word word;
  Role role;
};
constexpr std::array<RoleWord, 3> kRoleWords{{{"key", Role::Key}, {"series", Role::Series}, {"time", Role::Time}}};

void ParseInputLine(Parser& in, Input& input) {
  const auto start = in.place();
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
  } else if (!in.Sees(":", 1) && (in.Sees("order") || in.Sees("known") || in.Sees("define") || in.Sees("measure"))) {
    NotYet(start, "`" + std::string(in.token().text) + "` in an input");
  }
  auto [name, place] = in.Name("a column");
  if (!input.places.emplace(name, input.columns.size()).second) Refuse(place, "the column '" + name + "' is defined twice");
  in.Need(":", "a column of an input has a type, such as `price : float`");
  if (has_role) input.roles.push_back({role->role, input.columns.size(), place});
  input.columns.push_back({name, place, ParseType(in)});
  if (in.Sees("down")) NotYet(in.place(), "`down`");
}

void ParseTableLine(Parser& in, Table& table) {
  const auto start = in.place();
  const bool plain = !in.Sees("=", 1) && !in.Sees(":", 1);
  Line line{.kind = Line::Kind::Equation, .place = start};
  if (plain && in.Take("let")) {
    line.kind = Line::Kind::Let;
    std::tie(line.name, line.place) = in.Name();
    in.Need("=");
    if (in.Sees("this")) NotYet(in.place(), "`this`");
    line.value = in.Expression();
  } else if (plain && in.Take("keep")) {
    line.kind = Line::Kind::Keep;
    if (in.Sees("only")) NotYet(start, "`keep only`");
    line.all = in.Take("all");
    if (!line.all || in.Take("except")) line.names = in.Names("a column");
  } else {
    const auto word = in.token().text;
    const bool role = (words::Has(words::kRoles, word) || words::Has(words::kRolesLater, word)) && (word != "time" || in.SeesName(1));
    if (plain && (role || words::Has(words::kLinesLater, word))) NotYet(start, "a line with `" + std::string(in.token().text) + "`");
    std::tie(line.name, line.place) = in.Name("a column");
    if (in.Sees(":")) NotYet(in.place(), "a type in a table");
    if (!in.Take("=")) in.Fail("expected '=' after '" + line.name + "', found " + in.Found(), "a line of a table is `name = value`");
    line.value = in.Expression();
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
  if (table.kind == Table::Kind::Groups) {
    in.Need("by");
    do {
      if (in.Sees("time") && in.SeesName(1)) NotYet(in.place(), "`time` before a group key");
      table.keys.push_back(in.Name("a group key"));
      if (in.Sees("(")) in.Fail("a group key that is calculated has a name", "write `by sym, start = floor(ts, 5 min)`");
      if (in.Sees("=")) NotYet(in.place(), "a group key that is calculated");
    } while (in.Take(","));
    if (in.Sees("split")) NotYet(in.place(), "`split when`");
  }
  if (in.Sees(",")) NotYet(in.place(), "a table with a row for each point in time");
  if (in.Sees("where")) NotYet(in.place(), "`where`");
}
}  // namespace

Program Parse(std::string_view text) {
  if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size()))
    throw EngineError(ErrorCode::Invalid, "Sancho error: the program is not UTF-8 text");
  Program program;
  std::set<std::string, std::less<>> tables;
  const auto most_levels = detail::DepthLimit(kMostLevels);
  enum class In : uint8_t { Nothing, Input, Table } inside = In::Nothing;
  for (auto& [belongs, tokens] : SplitLines(text)) {
    detail::ChargePlanWork();
    Parser in(std::move(tokens), tables, most_levels);
    const auto start = in.place();
    if (belongs) {
      if (inside == In::Nothing) Refuse(start, "this line belongs to no table", "the first line of a declaration is not indented");
      if (inside == In::Input) ParseInputLine(in, program.inputs.back());
      else ParseTableLine(in, program.tables.back());
    } else {
      if (words::Has(words::kDeclarationsLater, in.token().text)) NotYet(start, "`" + std::string(in.token().text) + "` at the beginning of a line");
      const bool input = in.Take("input");
      if (!input && !in.Take("table"))
        in.Fail("expected 'input' or 'table', found " + in.Found(),
                in.Sees("=", 1) ? "the lines of a table are indented by two spaces"
                                : "a program is made of tables, such as `table t: each row of trades`, and indented lines below that give each row its values");
      auto [name, place] = in.Name();
      if (tables.contains(name)) Refuse(place, "there is a table '" + name + "' above", "choose another name");
      if (input) {
        program.inputs.push_back({name, place});
        inside = In::Input;
      } else {
        if (in.Sees("(") || in.Sees("=")) NotYet(in.place(), "a table with parameters");
        in.Need(":");
        Table table{.name = name, .place = place};
        ParseHeader(in, table);
        program.tables.push_back(std::move(table));
        inside = In::Table;
      }
      tables.insert(std::move(name));
    }
    in.End();
  }
  for (const auto& input : program.inputs)
    if (input.columns.empty()) Refuse(input.place, "the input '" + input.name + "' has no columns");
  if (program.tables.empty()) Refuse({}, "the program has no table", "for example `table fills: each row of trades`");
  return program;
}
}  // namespace quixote::sancho
