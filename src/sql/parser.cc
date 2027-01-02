// SPDX-License-Identifier: MIT
#include "sql/ast.h"
#include "cast_text.h"
#include "file_names.h"
#include "made_once.h"
#include "parquet/compression.h"
#include "stack_guard.h"
#include "sql/catalog.h"
#include "sql/interval.h"
#include "sql/planner_internal.h"
#include "sql/types.h"
#include "quixote/error.h"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <limits>
#include <new>
#include <unordered_set>
#include <utility>

namespace quixote::sql {
namespace {

constexpr size_t kMaxParseDepth = 128;
// Left-deep operator chains (a OR b OR ...) build ASTs as deep as the chain, which the
// binder walks recursively. Matches DuckDB's default max_expression_depth.
constexpr size_t kMaxChainLength = 1000;
constexpr size_t kMaxNestedTerms = 32;
// kMaxAstDepth also stops composed parenthesized chains from multiplying depth past
// stack limits during copy/bind/destroy.
static_assert(kMaxAstDepth == kMaxChainLength + 1);

enum class TokKind : uint8_t {
  Eof,
  Ident,
  QuotedIdent,
  Number,
  String,
  Param,
  Symbol,
};

struct Token {
  TokKind kind = TokKind::Eof;
  std::string text;       // unescaped/raw text (folded only when checking keywords)
  std::string folded;     // ASCII lowercase for unquoted Ident
  Position pos{};
  size_t begin = 0;
  size_t end = 0;
  bool is_float = false;
  int64_t param_num = 0;  // 0 for '?', >=1 for $N
};

bool IsIdentStart(unsigned char c) {
  return std::isalpha(c) || c == '_';
}
bool IsIdentChar(unsigned char c) {
  return std::isalnum(c) || c == '_' || c == '$';
}

// The tokens of the bytes from `begin` to `end`.
std::vector<Token> Tokenize(const SqlText& text, size_t begin = 0, size_t end = std::string::npos) {
  const auto input = std::string_view(text.sql()).substr(0, end);
  std::vector<Token> tokens;
  size_t i = begin;
  const auto advance = [&] { ++i; };
  while (i < input.size()) {
    const unsigned char c = static_cast<unsigned char>(input[i]);
    if (std::isspace(c)) { advance(); continue; }
    if (c == '-' && i + 1 < input.size() && input[i + 1] == '-') {
      while (i < input.size() && input[i] != '\n') advance();
      continue;
    }
    if (c == '/' && i + 1 < input.size() && input[i + 1] == '*') {
      const Position start{i, &text};
      int depth = 1;
      advance(); advance();
      while (i < input.size() && depth > 0) {
        if (input[i] == '/' && i + 1 < input.size() && input[i + 1] == '*') {
          ++depth; advance(); advance();
        } else if (input[i] == '*' && i + 1 < input.size() && input[i + 1] == '/') {
          --depth; advance(); advance();
        } else {
          advance();
        }
      }
      if (depth > 0) Fail(start, "unterminated block comment");
      continue;
    }
    const Position pos{i, &text};
    const size_t start = i;
    if (c == '\'') {
      advance();
      std::string value;
      bool closed = false;
      while (i < input.size()) {
        if (input[i] == '\'') {
          advance();
          if (i < input.size() && input[i] == '\'') {
            value.push_back('\'');
            advance();
          } else {
            closed = true;
            break;
          }
        } else {
          value.push_back(input[i]);
          advance();
        }
      }
      if (!closed) Fail(pos, "unterminated string literal");
      tokens.push_back({TokKind::String, std::move(value), {}, pos, start, i});
      continue;
    }
    if (c == '"') {
      advance();
      std::string value;
      bool closed = false;
      while (i < input.size()) {
        if (input[i] == '"') {
          advance();
          if (i < input.size() && input[i] == '"') {
            value.push_back('"');
            advance();
          } else {
            closed = true;
            break;
          }
        } else {
          value.push_back(input[i]);
          advance();
        }
      }
      if (!closed) Fail(pos, "unterminated quoted identifier");
      if (value.empty()) Fail(pos, "empty quoted identifier");
      tokens.push_back({TokKind::QuotedIdent, value, detail::FoldAscii(value), pos, start, i});
      continue;
    }
    if (std::isdigit(c) || (c == '.' && i + 1 < input.size() && std::isdigit(static_cast<unsigned char>(input[i + 1])))) {
      bool has_dot = false, has_exp = false;
      auto digit_at = [&](size_t at) {
        return at < input.size() && std::isdigit(static_cast<unsigned char>(input[at]));
      };
      // One underscore may separate two digits: 1_000.
      auto take_digits = [&]() {
        while (digit_at(i)) {
          advance();
          if (i < input.size() && input[i] == '_' && digit_at(i + 1)) advance();
        }
      };
      take_digits();
      if (i < input.size() && input[i] == '.') {
        has_dot = true;
        advance();
        take_digits();
      }
      // Without digits after it, the letter starts a word: THEN 3else 4end.
      if (i < input.size() && (input[i] == 'e' || input[i] == 'E')) {
        const bool has_sign = i + 1 < input.size() && (input[i + 1] == '+' || input[i + 1] == '-');
        if (digit_at(i + (has_sign ? 2 : 1))) {
          has_exp = true;
          advance();
          if (has_sign) advance();
          take_digits();
        }
      }
      std::string text(input.substr(start, i - start));
      std::erase(text, '_');
      if (text.front() == '.') text.insert(text.begin(), '0');
      Token tok{TokKind::Number, std::move(text), {}, pos, start, i};
      tok.is_float = has_exp;
      if (has_dot && !has_exp) tok.folded = ".";  // Marker for decimal vs integer
      tokens.push_back(std::move(tok));
      continue;
    }
    if (IsIdentStart(c)) {
      while (i < input.size() && IsIdentChar(static_cast<unsigned char>(input[i]))) advance();
      std::string text(input.substr(start, i - start));
      std::string folded = detail::FoldAscii(text);
      tokens.push_back({TokKind::Ident, std::move(text), std::move(folded), pos, start, i});
      continue;
    }
    if (c == '?') {
      advance();
      Token tok{TokKind::Param, "?", {}, pos, start, i};
      tok.param_num = 0;
      tokens.push_back(std::move(tok));
      continue;
    }
    if (c == '$' && i + 1 < input.size() && std::isdigit(static_cast<unsigned char>(input[i + 1]))) {
      advance();
      const size_t num_start = i;
      while (i < input.size() && std::isdigit(static_cast<unsigned char>(input[i]))) advance();
      const auto num_sv = input.substr(num_start, i - num_start);
      int64_t n = 0;
      auto [end, ec] = std::from_chars(num_sv.data(), num_sv.data() + num_sv.size(), n);
      if (ec != std::errc{} || end != num_sv.data() + num_sv.size() || n < 1 || n > 65535)
        Fail(pos, "invalid positional parameter $" + std::string(num_sv));
      Token tok{TokKind::Param, std::string(input.substr(start, i - start)), {}, pos, start, i};
      tok.param_num = n;
      tokens.push_back(std::move(tok));
      continue;
    }
    // Three- and two-character operators
    if (i + 2 < input.size() && input.substr(i, 3) == "!~*") {
      advance(); advance(); advance();
      tokens.push_back({TokKind::Symbol, "!~*", {}, pos, start, i});
      continue;
    }
    if (i + 1 < input.size()) {
      const std::string_view two = input.substr(i, 2);
      if (two == "<=" || two == ">=" || two == "<>" || two == "!=" || two == "||" || two == "::" || two == "<<" || two == ">>" || two == "&&" || two == "@>" || two == "<@" || two == "**" || two == ":=" || two == "=>" ||
          two == "!~" || two == "~*" ||
          (two == "//" && !(i + 2 < input.size() && input[i + 2] == '*'))) {
        advance(); advance();
        tokens.push_back({TokKind::Symbol, std::string(two), {}, pos, start, i});
        continue;
      }
    }
    if (std::string_view("+-*/%<>=~(),.;[]{}:&|^").find(static_cast<char>(c)) != std::string_view::npos) {
      advance();
      tokens.push_back({TokKind::Symbol, std::string(1, static_cast<char>(c)), {}, pos, start, i});
      continue;
    }
    // All bytes of it, or who reads the error may refuse it as text.
    size_t rest = i + 1;
    while (rest < input.size() && (static_cast<unsigned char>(input[rest]) & 0xC0) == 0x80) ++rest;
    Fail(pos, "unexpected character: '" + (c < 0x80 || rest > i + 1 ? std::string(input.substr(i, rest - i)) : "?") + "'");
  }
  // Empty lines and comments may follow. What is missing is missing before them.
  const Position last{tokens.empty() ? begin : tokens.back().end, &text};
  tokens.push_back({TokKind::Eof, {}, {}, last, input.size(), input.size()});
  return tokens;
}

// An initializer_list holds const elements, so assigning it to args copies
// every subtree. Move each operand once, even in a long left-associative chain.
void SetArgs(ExprAst& expr, auto&&... operands) {
  expr.args.reserve(sizeof...(operands));
  (expr.args.push_back(std::forward<decltype(operands)>(operands)), ...);
}

class Parser {
 public:
  Parser(std::shared_ptr<const SqlText> text, std::vector<Token> tokens, HostAggregateNames host_aggregates, const LimitValues* limits = nullptr)
      : text_(std::move(text)), source_(text_->sql()), tokens_(std::move(tokens)), host_aggregates_(std::move(host_aggregates)), limits_(limits) {}

  std::vector<StatementAst> ParseAll() {
    std::vector<StatementAst> stmts;
    while (!AtEof()) {
      if (MatchSym(";")) continue;
      const size_t stmt_start = Peek().begin;
      const Position stmt_pos = Peek().pos;
      ResetParams();
      StatementBody body = ParseStatementBody();
      const size_t stmt_end = tokens_[pos_ > 0 ? pos_ - 1 : 0].end;
      StatementAst stmt;
      stmt.body = std::move(body);
      stmt.param_count = param_count_;
      stmt.numbered_params = seen_numbered_;
      stmt.source_pos = stmt_pos;
      stmt.limit_params = limit_params_;
      stmt.text = text_;
      if (stmt_end >= stmt_start && stmt_end <= source_.size()) stmt.source_text = source_.substr(stmt_start, stmt_end - stmt_start);
      stmts.push_back(std::move(stmt));
      if (!AtEof() && !MatchSym(";"))
        Fail(Peek().pos, "unexpected token after statement: " + Describe(Peek()));
    }
    if (stmts.empty()) Fail({0, text_.get()}, "empty SQL statement");
    return stmts;
  }

  StatementAst ParseSingle() {
    while (MatchSym(";")) {}
    if (AtEof()) Fail({0, text_.get()}, "empty SQL statement");
    const size_t stmt_start = Peek().begin;
    const Position stmt_pos = Peek().pos;
    ResetParams();
    StatementBody body = ParseStatementBody();
    const size_t stmt_end = tokens_[pos_ > 0 ? pos_ - 1 : 0].end;
    while (MatchSym(";")) {}
    if (!AtEof()) Fail(Peek().pos, "unexpected trailing token: " + Describe(Peek()));
    StatementAst stmt;
    stmt.body = std::move(body);
    stmt.param_count = param_count_;
    stmt.numbered_params = seen_numbered_;
    stmt.source_pos = stmt_pos;
    stmt.limit_params = limit_params_;
    stmt.text = text_;
    if (stmt_end >= stmt_start && stmt_end <= source_.size()) stmt.source_text = source_.substr(stmt_start, stmt_end - stmt_start);
    return stmt;
  }

 private:
  struct DepthGuard {
    size_t& d;
    Position pos;
    DepthGuard(size_t& depth, Position p) : d(depth), pos(p) {
      if (++d > kMaxParseDepth || detail::StackIsLow())
        Fail(pos, "SQL nesting depth exceeds limit");
    }
    ~DepthGuard() { --d; }
  };

  void CountChain(size_t& links, Position p) {
    if (++links > kMaxChainLength) Fail(p, "SQL expression chain exceeds the depth limit");
  }

  // Gives a node its operands, which completes it.
  void Finish(ExprAst& e, auto&&... operands) {
    SetArgs(e, std::forward<decltype(operands)>(operands)...);
    FinalizeExpr(e);
  }
  void FinalizeExpr(ExprAst& e, uint32_t extra = 0) {
    uint32_t child = 0;
    for (const auto& a : e.args) child = std::max(child, a.ast_depth);
    if (e.filter) child = std::max(child, e.filter->ast_depth);
    if (e.window) {
      for (const auto& p : e.window->partition_by) child = std::max(child, p.ast_depth);
      for (const auto& o : e.window->order_by) child = std::max(child, o.expr.ast_depth);
      if (const auto& frame = e.window->frame) {
        for (const auto* bound : {&frame->start, &frame->end})
          if (bound->offset) child = std::max(child, bound->offset->ast_depth);
      }
    }
    const uint64_t next = static_cast<uint64_t>(child) + 1 + extra;
    if (next > detail::DepthLimit(kMaxAstDepth)) Fail(e.pos, "SQL expression exceeds the depth limit");
    e.ast_depth = static_cast<uint32_t>(next);
    SetNesting(e);
  }

  void FinalizeJoin(TableRefAst& j) {
    uint32_t child = 0;
    if (j.left) child = std::max(child, j.left->ast_depth);
    if (j.right) child = std::max(child, j.right->ast_depth);
    const uint64_t next = static_cast<uint64_t>(child) + 1;
    if (next > detail::DepthLimit(kMaxAstDepth)) Fail(j.pos, "SQL join chain exceeds the depth limit");
    j.ast_depth = static_cast<uint32_t>(next);
    SetNesting(j);
  }

  void FinalizeQuery(QueryAst& q, uint32_t left_depth, uint32_t right_depth) {
    const uint64_t next = static_cast<uint64_t>(std::max(left_depth, right_depth)) + 1;
    if (next > detail::DepthLimit(kMaxAstDepth)) Fail(q.pos, "SQL set operation chain exceeds the depth limit");
    q.ast_depth = static_cast<uint32_t>(next);
    SetNesting(q);
  }

  void ResetParams() {
    param_count_ = 0;
    seen_qmark_ = false;
    seen_numbered_ = false;
    limit_params_.clear();
  }

  // The number of the parameter at this place, from 1.
  int64_t TakeParam() {
    const auto& t = Peek();
    const auto number = t.param_num;
    if (number == 0) {
      if (seen_numbered_) Fail(t.pos, "cannot mix '?' and '$N' parameters in one statement");
      seen_qmark_ = true;
      ++param_count_;
    } else {
      if (seen_qmark_) Fail(t.pos, "cannot mix '?' and '$N' parameters in one statement");
      seen_numbered_ = true;
      param_count_ = std::max(param_count_, static_cast<size_t>(number));
    }
    Advance();
    return number == 0 ? static_cast<int64_t>(param_count_) : number;
  }

  const Token& Peek(size_t offset = 0) const {
    const size_t idx = std::min(pos_ + offset, tokens_.size() - 1);
    return tokens_[idx];
  }
  const Token& Advance() {
    const Token& tok = Peek();
    if (pos_ + 1 < tokens_.size()) ++pos_;
    return tok;
  }
  bool AtEof() const { return Peek().kind == TokKind::Eof; }
  bool AtSym(std::string_view s, size_t offset = 0) const {
    const auto& t = Peek(offset);
    return t.kind == TokKind::Symbol && t.text == s;
  }
  bool MatchSym(std::string_view s) {
    if (AtSym(s)) { Advance(); return true; }
    return false;
  }
  void ExpectSym(std::string_view s) {
    if (!MatchSym(s)) Fail(Peek().pos, "expected '" + std::string(s) + "', got " + Describe(Peek()));
  }
  bool AtKw(std::string_view kw, size_t offset = 0) const {
    const auto& t = Peek(offset);
    return t.kind == TokKind::Ident && t.folded == kw;
  }
  bool MatchKw(std::string_view kw) {
    if (AtKw(kw)) { Advance(); return true; }
    return false;
  }
  void ExpectKw(std::string_view kw) {
    if (!MatchKw(kw)) Fail(Peek().pos, "expected keyword " + std::string(kw) + ", got " + Describe(Peek()));
  }
  static std::string Describe(const Token& t) {
    if (t.kind == TokKind::Eof) return "end of input";
    return "'" + t.text + "'";
  }

  static bool IsAliasStopKeyword(std::string_view kw) {
    const auto& stops = detail::MadeOnce([] { return std::unordered_set<std::string_view>{
        "select", "from", "where", "group", "having", "order", "limit", "offset", "fetch",
        "union", "intersect", "except", "join", "inner", "left", "right", "full",
        "cross", "semi", "anti", "natural", "on", "using", "into", "values", "set",
        "when", "then", "else", "end", "and", "or", "window", "qualify", "as",
        "asc", "desc", "nulls", "over", "filter", "to", "format",
    }; });
    return stops.count(kw) > 0;
  }

  std::string ParseIdent() {
    const auto& t = Peek();
    if (t.kind == TokKind::Ident || t.kind == TokKind::QuotedIdent) {
      std::string out = t.text;
      Advance();
      return out;
    }
    Fail(t.pos, "expected identifier, got " + Describe(t));
  }

  std::string ParseOptionalAlias() {
    if (MatchKw("as")) return ParseIdent();
    const auto& t = Peek();
    if (t.kind == TokKind::QuotedIdent) { Advance(); return t.text; }
    if (t.kind == TokKind::Ident && !IsAliasStopKeyword(t.folded)) {
      // DuckDB reads 0x10 as 0 AS x10. PostgreSQL rejects it or reads 16.
      if (pos_ > 0) {
        const auto& prev = tokens_[pos_ - 1];
        if (prev.end == t.begin && (prev.kind == TokKind::Number || (prev.kind == TokKind::Param && prev.param_num > 0)))
          Fail(prev.pos, "invalid " + std::string(prev.kind == TokKind::Number ? "number" : "parameter") + " '" +
                             std::string(source_.substr(prev.begin, t.end - prev.begin)) + "'; to use '" + t.text +
                             "' as an alias, put a space before it");
      }
      Advance();
      return t.text;
    }
    return {};
  }

  // The words name tables too, but not the one a join follows.
  bool AtAsofOrPositionalJoin(size_t k = 0) const {
    return (AtKw("asof", k) || AtKw("positional", k)) &&
           (AtKw("join", k + 1) || AtKw("inner", k + 1) || AtKw("left", k + 1) || AtKw("right", k + 1) || AtKw("full", k + 1) ||
            AtKw("semi", k + 1) || AtKw("anti", k + 1));
  }

  std::string ParseOptionalTableAlias() { return AtAsofOrPositionalJoin() ? std::string{} : ParseOptionalAlias(); }

  std::vector<std::string> ParseColumnAliasList() {
    std::vector<std::string> cols;
    ExpectSym("(");
    do {
      cols.push_back(ParseIdent());
    } while (MatchSym(","));
    ExpectSym(")");
    return cols;
  }

  // Steps over `name =>` or `name :=` in front of an argument and returns the name. Empty if there is none.
  // With `equals`, also over `name =`, as DuckDB writes it. Elsewhere that compares.
  std::string ParseArgumentName(bool equals = false) {
    if (Peek().kind != TokKind::Ident && Peek().kind != TokKind::QuotedIdent) return {};
    if (!AtSym("=>", 1) && !AtSym(":=", 1) && !(equals && AtSym("=", 1))) return {};
    auto name = Advance().text;
    Advance();
    return name;
  }

  void ParseQualifiedName(std::string& catalog, std::string& schema, std::string& name) {
    std::vector<std::string> parts;
    parts.push_back(ParseIdent());
    while (MatchSym(".")) parts.push_back(ParseIdent());
    if (parts.size() == 1) { name = std::move(parts[0]); }
    else if (parts.size() == 2) { schema = std::move(parts[0]); name = std::move(parts[1]); }
    else if (parts.size() == 3) {
      catalog = std::move(parts[0]);
      schema = std::move(parts[1]);
      name = std::move(parts[2]);
    } else {
      Fail(Peek().pos, "too many qualifiers in object name");
    }
  }

  StatementBody ParseStatementBody() {
    // Per statement, not per clause: a grouping key that contains a subquery
    // with its own GROUP BY must not reset the enclosing statement's counts.
    grouping_nodes_ = 0;
    parse_work_ = 0;
    if (AtKw("explain")) return ParseExplain();
    if (AtKw("create")) return ParseCreate();
    if (AtKw("drop")) return ParseDrop();
    if (AtKw("alter")) return ParseAlter();
    if (AtKw("copy")) return ParseCopy();
    if (AtKw("show")) return ParseShow();
    if (AtKw("describe") || AtKw("desc")) return ParseDescribe();
    if (AtKw("insert")) return ParseInsert();
    if (AtKw("delete")) {
      DeleteAst del;
      del.pos = Peek().pos;
      ExpectKw("delete");
      ExpectKw("from");
      ParseQualifiedName(del.catalog, del.schema, del.name);
      if (MatchKw("where")) del.where = ParseExpr();
      return del;
    }
    if (AtKw("update")) {
      UpdateAst up;
      up.pos = Peek().pos;
      ExpectKw("update");
      ParseQualifiedName(up.catalog, up.schema, up.name);
      up.assignments = ParseAssignments();
      if (MatchKw("where")) up.where = ParseExpr();
      return up;
    }
    if (AtKw("merge")) return ParseMerge();
    return ParseQuery();
  }

  // SET column = value, ...
  std::vector<std::pair<std::string, ExprAst>> ParseAssignments() {
    std::vector<std::pair<std::string, ExprAst>> assignments;
    ExpectKw("set");
    do {
      std::string column = ParseIdent();
      ExpectSym("=");
      assignments.emplace_back(std::move(column), ParseExpr());
    } while (MatchSym(","));
    return assignments;
  }

  MergeAst ParseMerge() {
    MergeAst merge;
    merge.pos = Peek().pos;
    ExpectKw("merge");
    ExpectKw("into");
    ParseQualifiedName(merge.catalog, merge.schema, merge.name);
    merge.alias = ParseOptionalAlias();
    if (merge.alias.empty()) merge.alias = merge.name;
    ExpectKw("using");
    merge.source = ParseJoinedTable();
    ExpectKw("on");
    merge.on = ParseExpr();
    if (!AtKw("when")) Fail(Peek().pos, "expected WHEN [NOT] MATCHED, got " + Describe(Peek()));
    for (size_t clauses = 0; AtKw("when");) {
      CountChain(clauses, Peek().pos);
      merge.clauses.push_back(ParseMergeClause());
    }
    return merge;
  }

  MergeClauseAst ParseMergeClause() {
    using Rows = MergeClauseAst::Rows;
    using Action = MergeClauseAst::Action;
    MergeClauseAst clause;
    clause.pos = Peek().pos;
    ExpectKw("when");
    if (MatchKw("not")) clause.rows = Rows::NotMatched;
    ExpectKw("matched");
    if (clause.rows == Rows::NotMatched && MatchKw("by")) {
      if (MatchKw("source")) clause.rows = Rows::NotMatchedBySource;
      else if (!MatchKw("target")) Fail(Peek().pos, "expected SOURCE or TARGET, got " + Describe(Peek()));
    }
    if (MatchKw("and")) clause.condition = ParseExpr();
    ExpectKw("then");
    const Position action = Peek().pos;
    if (MatchKw("do")) {
      ExpectKw("nothing");
    } else if (MatchKw("delete")) {
      clause.action = Action::Delete;
    } else if (MatchKw("update")) {
      clause.action = Action::Update;
      if (AtKw("set") && AtSym("*", 1))
        Fail(action, "UPDATE SET * is not supported; assign each column", ErrorCode::NotImplemented);
      clause.assignments = ParseAssignments();
    } else if (MatchKw("insert")) {
      clause.action = Action::Insert;
      if (AtSym("*")) Fail(action, "INSERT * is not supported; write the VALUES", ErrorCode::NotImplemented);
      if (AtSym("(")) clause.columns = ParseColumnAliasList();
      ExpectKw("values");
      ExpectSym("(");
      do { clause.values.push_back(ParseExpr()); } while (MatchSym(","));
      ExpectSym(")");
      if (AtSym(",")) Fail(Peek().pos, "INSERT in MERGE adds one row for each row of the source, so VALUES has one row");
    } else {
      Fail(action, "expected UPDATE, DELETE, INSERT or DO NOTHING, got " + Describe(Peek()));
    }
    const bool inserts = clause.action == Action::Insert;
    if (clause.rows == Rows::NotMatched && !inserts && clause.action != Action::Nothing)
      Fail(action, "WHEN NOT MATCHED has no row of the table to change; use INSERT, or WHEN NOT MATCHED BY SOURCE");
    if (clause.rows != Rows::NotMatched && inserts) Fail(action, "INSERT needs WHEN NOT MATCHED");
    return clause;
  }

  InsertAst ParseInsert() {
    InsertAst ins;
    ins.pos = Peek().pos;
    ExpectKw("insert");
    ExpectKw("into");
    ParseQualifiedName(ins.catalog, ins.schema, ins.name);
    // A parenthesized column list, not a parenthesized query.
    if (AtSym("(") && !LookaheadIsQuery()) ins.columns = ParseColumnAliasList();
    ins.query = std::make_shared<QueryAst>(ParseQuery());
    // After a table or an expression, it was read as an alias.
    const bool alias = tokens_[pos_ - 1].folded == "returning" && Peek().kind != TokKind::Eof && !AtSym(";");
    if (alias || AtKw("returning"))
      Fail(tokens_[alias ? pos_ - 1 : pos_].pos, "INSERT does not support RETURNING", ErrorCode::NotImplemented);
    return ins;
  }

  ColumnDefAst ParseColumnDef() {
    ColumnDefAst c;
    c.pos = Peek().pos;
    c.name = ParseIdent();
    ExprAst placeholder;
    placeholder.pos = c.pos;
    c.type = ParseTypeRef(Peek().pos, std::move(placeholder));
    if (MatchKw("not")) {
      ExpectKw("null");
      c.not_null = true;
    } else {
      (void)MatchKw("null");
    }
    if (!AtSym(",") && !AtSym(")"))
      Fail(Peek().pos, "unsupported column constraint: " + Describe(Peek()), ErrorCode::NotImplemented);
    return c;
  }

  ExplainAst ParseExplain() {
    const Position p = Peek().pos;
    ExpectKw("explain");
    bool analyze = MatchKw("analyze");
    auto q = std::make_shared<QueryAst>(ParseQuery());
    return ExplainAst{p, analyze, std::move(q)};
  }

  bool ParseIfNotExists(bool or_replace) {
    const Position p = Peek().pos;
    if (!MatchKw("if")) return false;
    ExpectKw("not");
    ExpectKw("exists");
    if (or_replace) Fail(p, "CREATE takes either OR REPLACE or IF NOT EXISTS, not both");
    return true;
  }

  StatementBody ParseCreate() {
    const Position p = Peek().pos;
    ExpectKw("create");
    bool or_replace = false;
    if (MatchKw("or")) { ExpectKw("replace"); or_replace = true; }
    bool temp = MatchKw("temp") || MatchKw("temporary");
    if (MatchKw("view")) {
      CreateViewAst v;
      v.pos = p;
      v.or_replace = or_replace;
      v.temporary = temp;
      v.if_not_exists = ParseIfNotExists(or_replace);
      ParseQualifiedName(v.catalog, v.schema, v.name);
      if (AtSym("(")) v.columns = ParseColumnAliasList();
      ExpectKw("as");
      const size_t q_start = Peek().begin;
      v.query = std::make_shared<QueryAst>(ParseQuery());
      const size_t q_end = tokens_[pos_ > 0 ? pos_ - 1 : 0].end;
      if (q_end >= q_start && q_end <= source_.size())
        v.query_sql = std::string(source_.substr(q_start, q_end - q_start));
      return v;
    }
    if (MatchKw("table")) {
      CreateTableAsAst t;
      t.pos = p;
      t.or_replace = or_replace;
      t.temporary = temp;
      t.if_not_exists = ParseIfNotExists(or_replace);
      ParseQualifiedName(t.catalog, t.schema, t.name);
      if (MatchSym("(")) {
        do { t.columns.push_back(ParseColumnDef()); } while (MatchSym(","));
        ExpectSym(")");
        return t;
      }
      ExpectKw("as");
      t.query = std::make_shared<QueryAst>(ParseQuery());
      return t;
    }
    Fail(Peek().pos, "expected VIEW or TABLE after CREATE, got " + Describe(Peek()));
  }

  StatementBody ParseDrop() {
    const Position p = Peek().pos;
    ExpectKw("drop");
    if (MatchKw("view")) {
      DropViewAst d;
      d.pos = p;
      if (MatchKw("if")) { ExpectKw("exists"); d.if_exists = true; }
      ParseQualifiedName(d.catalog, d.schema, d.name);
      return d;
    }
    if (MatchKw("table")) {
      DropTableAst d;
      d.pos = p;
      if (MatchKw("if")) { ExpectKw("exists"); d.if_exists = true; }
      ParseQualifiedName(d.catalog, d.schema, d.name);
      return d;
    }
    Fail(Peek().pos, "expected VIEW or TABLE after DROP, got " + Describe(Peek()));
  }

  AlterTableAst ParseAlter() {
    AlterTableAst a;
    a.pos = Peek().pos;
    ExpectKw("alter");
    ExpectKw("table");
    ParseQualifiedName(a.catalog, a.schema, a.name);
    if (!AtKw("add") || !AtKw("primary", 1) || !AtKw("key", 2))
      Fail(Peek().pos, "ALTER TABLE only supports ADD PRIMARY KEY (columns) NOT ENFORCED", ErrorCode::NotImplemented);
    Advance(); Advance(); Advance();
    a.primary_key = ParseColumnAliasList();
    // Nothing checks the key, and the statement has to say so.
    if (!AtKw("not") || !AtKw("enforced", 1))
      Fail(Peek().pos, "a primary key is not checked; write NOT ENFORCED after its columns", ErrorCode::NotImplemented);
    Advance(); Advance();
    return a;
  }

  CopyAst ParseCopy() {
    CopyAst c;
    c.pos = Peek().pos;
    ExpectKw("copy");
    if (MatchSym("(")) {
      c.query = std::make_shared<QueryAst>(ParseQuery());
      ExpectSym(")");
    } else {
      // COPY table_name TO 'path'
      auto ref = std::make_shared<TableRefAst>();
      ref->kind = TableRefKind::Table;
      ref->pos = Peek().pos;
      ParseQualifiedName(ref->catalog, ref->schema, ref->name);
      SelectAst sel;
      sel.pos = ref->pos;
      SelectItemAst star;
      star.expr.kind = ExprKind::Star;
      star.expr.pos = ref->pos;
      sel.items.push_back(std::move(star));
      sel.from = std::move(ref);
      c.query = std::make_shared<QueryAst>();
      c.query->pos = c.pos;
      c.query->body = std::move(sel);
    }
    ExpectKw("to");
    if (Peek().kind != TokKind::String) Fail(Peek().pos, "expected destination path string in COPY TO");
    const Position path_at = Peek().pos;
    c.path = Advance().text;
    bool names_format = false;
    if (MatchSym("(")) {
      if (!AtSym(")")) names_format = ParseCopyOptions(c);
      ExpectSym(")");
    }
    if (names_format) return c;
    // Nobody looks for a Parquet file behind such a name. Whoever wants one says so.
    if (const auto kind = detail::OtherKindOfFile(c.path); kind == "a Vortex file")
      Fail(path_at, "'" + c.path + "' is the name of a Vortex file, and COPY writes Parquet. Write (FORMAT VORTEX) behind it", ErrorCode::Invalid);
    else if (!kind.empty())
      Fail(path_at, "'" + c.path + "' is the name of " + std::string(kind) + ", and COPY writes only Parquet and Vortex. Write (FORMAT PARQUET) behind it for a Parquet file with this name",
           ErrorCode::NotImplemented);
    return c;
  }

  // What stands in the parentheses after the path. Anything that is wrong is an error here, before a script runs its first
  // statement and before a file is opened: an option taken for another one could replace a file that should stay. Returns
  // whether FORMAT is among them.
  bool ParseCopyOptions(CopyAst& c) {
    std::vector<std::string> given;
    Position format_at, compression_at, level_at, bloom_cols_at, bloom_ratio_at, bloom_bytes_at;
    do {
      const Position p = Peek().pos;
      const auto opt = detail::FoldAscii(ParseIdent());
      if (opt != "format" && opt != "compression" && opt != "compression_level" && opt != "overwrite" &&
          opt != "bloom_filter_columns" && opt != "bloom_filter_false_positive_ratio" &&
          opt != "bloom_filter_max_bytes")
        Fail(p, "unsupported COPY option: " + opt, ErrorCode::NotImplemented);
      if (std::ranges::find(given, opt) != given.end()) Fail(p, "COPY has the option " + opt + " twice");
      given.push_back(opt);
      if (opt == "overwrite" && (AtSym(",") || AtSym(")"))) {
        c.overwrite = true;
        continue;
      }
      if (opt == "bloom_filter_columns") {
        bloom_cols_at = p;
        c.bloom_filter_columns = ParseColumnAliasList();
        continue;
      }
      const auto& t = Peek();
      if (opt == "compression_level") {
        const auto* end = t.text.data() + t.text.size();
        int level = 0;
        if (t.kind != TokKind::Number || std::from_chars(t.text.data(), end, level).ptr != end)
          Fail(t.pos, "expected an integer for COMPRESSION_LEVEL");
        c.compression_level = level;
        level_at = t.pos;
      } else if (opt == "bloom_filter_false_positive_ratio") {
        if (t.kind != TokKind::Number)
          Fail(t.pos, "expected a number between 0 and 1 for BLOOM_FILTER_FALSE_POSITIVE_RATIO");
        const double ratio = ParseSqlDouble(t.text, t.pos);
        if (!(ratio > 0.0 && ratio < 1.0))
          Fail(t.pos, "BLOOM_FILTER_FALSE_POSITIVE_RATIO must be between 0 and 1");
        c.bloom_filter_false_positive_ratio = ratio;
        bloom_ratio_at = t.pos;
      } else if (opt == "bloom_filter_max_bytes") {
        const auto* end = t.text.data() + t.text.size();
        uint64_t bytes = 0;
        if (t.kind != TokKind::Number || std::from_chars(t.text.data(), end, bytes).ptr != end ||
            bytes < 32u || bytes > (8u << 20))
          Fail(t.pos, "BLOOM_FILTER_MAX_BYTES must be an integer between 32 and 8388608");
        c.bloom_filter_max_bytes = static_cast<uint32_t>(bytes);
        bloom_bytes_at = t.pos;
      } else if (opt == "overwrite") {
        const bool word = t.kind == TokKind::String || t.kind == TokKind::Ident || t.kind == TokKind::QuotedIdent || t.kind == TokKind::Number;
        if (!word || !detail::ParseSqlBoolean(t.text, c.overwrite)) Fail(t.pos, "OVERWRITE is true or false, not " + Describe(t));
      } else {
        if ((t.kind != TokKind::String && t.kind != TokKind::Ident && t.kind != TokKind::QuotedIdent) || t.text.empty())
          Fail(t.pos, "expected a name for " + std::string(opt == "format" ? "FORMAT" : "COMPRESSION") + ", got " + Describe(t));
        (opt == "format" ? c.format : c.compression) = detail::FoldAscii(t.text);
        (opt == "format" ? format_at : compression_at) = t.pos;
      }
      Advance();
    } while (MatchSym(","));
    // The options can stand in any order, so what they mean together is known only now.
    if (!detail::KnownFileFormat(c.format))
      Fail(format_at, "COPY only supports FORMAT PARQUET or FORMAT VORTEX", ErrorCode::NotImplemented);
    if (c.format != "parquet") {
      if (!c.compression.empty() || c.compression_level)
        Fail(c.compression.empty() ? level_at : compression_at, detail::FileFormatLabel(c.format) + " files do not take a COPY compression option");
      if (!c.bloom_filter_columns.empty() || c.bloom_filter_false_positive_ratio || c.bloom_filter_max_bytes)
        Fail(!c.bloom_filter_columns.empty() ? bloom_cols_at : c.bloom_filter_false_positive_ratio ? bloom_ratio_at : bloom_bytes_at,
             detail::FileFormatLabel(c.format) + " files do not take a COPY Bloom filter option");
      return true;
    }
    const auto codec = c.compression.empty() ? ParquetCompression::Zstd : detail::ParquetCodec(c.compression);
    if (!codec) Fail(compression_at, "unknown Parquet compression: " + c.compression);
    if (c.compression_level)
      if (const auto wrong = detail::WrongParquetLevel(*codec, *c.compression_level); !wrong.empty()) Fail(level_at, wrong);
    if (c.bloom_filter_columns.empty() && (c.bloom_filter_false_positive_ratio || c.bloom_filter_max_bytes))
      Fail(c.bloom_filter_false_positive_ratio ? bloom_ratio_at : bloom_bytes_at,
           std::string(c.bloom_filter_false_positive_ratio ? "BLOOM_FILTER_FALSE_POSITIVE_RATIO" : "BLOOM_FILTER_MAX_BYTES") +
               " requires BLOOM_FILTER_COLUMNS");
    return std::ranges::find(given, "format") != given.end();
  }

  ShowTablesAst ParseShow() {
    ShowTablesAst s;
    s.pos = Peek().pos;
    ExpectKw("show");
    ExpectKw("tables");
    if (MatchKw("from") || MatchKw("in")) {
      s.scope_first = ParseIdent();
      if (MatchSym(".")) {
        s.scope_second = ParseIdent();
      }
    }
    return s;
  }

  DescribeAst ParseDescribe() {
    DescribeAst d;
    d.pos = Peek().pos;
    Advance();  // DESCRIBE or DESC
    if (AtQueryStart() || AtSym("(")) {
      d.query = std::make_shared<QueryAst>(ParseQuery());
    } else if (Peek().kind == TokKind::String) {
      const Position p = Peek().pos;
      auto from = std::make_shared<TableRefAst>();
      from->kind = TableRefKind::TableFunc;
      from->pos = p;
      from->name = "read_parquet";
      auto arg = Node(ExprKind::String, p);
      arg.text = Advance().text;
      from->func_args.push_back(std::move(arg));
      SelectAst sel;
      sel.pos = p;
      SelectItemAst star;
      star.expr.kind = ExprKind::Star;
      star.expr.pos = p;
      sel.items.push_back(std::move(star));
      sel.from = std::move(from);
      QueryAst q;
      q.pos = p;
      q.body = std::move(sel);
      d.query = std::make_shared<QueryAst>(std::move(q));
    } else {
      ParseQualifiedName(d.catalog, d.schema, d.name);
    }
    return d;
  }

  QueryAst ParseQuery() {
    DepthGuard guard(depth_, Peek().pos);
    const CountScope inside(queries_);
    std::vector<CteAst> ctes;
    if (MatchKw("with")) {
      const bool recursive = MatchKw("recursive");
      do {
        CteAst cte;
        cte.recursive = recursive;
        cte.pos = Peek().pos;
        cte.name = ParseIdent();
        if (AtSym("(")) cte.column_aliases = ParseColumnAliasList();
        if (recursive && AtKw("using")) Fail(Peek().pos, "USING KEY is not supported", ErrorCode::NotImplemented);
        ExpectKw("as");
        if (MatchKw("materialized") || (MatchKw("not") && MatchKw("materialized"))) {}
        ExpectSym("(");
        cte.query = std::make_shared<QueryAst>(ParseQuery());
        ExpectSym(")");
        ctes.push_back(std::move(cte));
      } while (MatchSym(","));
    }
    QueryAst q = ParseSetUnion();
    q.ctes = std::move(ctes);
    ParseOrderLimitOffset(q);
    SetNesting(q);
    return q;
  }

  QueryAst ParseSetUnion() {
    QueryAst left = ParseSetIntersect();
    size_t links = 0;
    while (AtKw("union") || AtKw("except")) {
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      const bool is_union = MatchKw("union");
      if (!is_union) ExpectKw("except");
      bool all = MatchKw("all");
      if (!all) MatchKw("distinct");
      const bool by_name = is_union && MatchByName();
      QueryAst right = ParseSetIntersect();
      const uint32_t ld = left.ast_depth;
      const uint32_t rd = right.ast_depth;
      QueryAst combined;
      combined.pos = p;
      combined.body = SetOpAst{
          is_union ? (all ? SetOpKind::UnionAll : SetOpKind::Union)
                   : (all ? SetOpKind::ExceptAll : SetOpKind::Except),
          std::make_shared<QueryAst>(std::move(left)),
          std::make_shared<QueryAst>(std::move(right)),
          p,
          by_name,
      };
      FinalizeQuery(combined, ld, rd);
      left = std::move(combined);
    }
    return left;
  }

  bool MatchByName() {
    if (!AtKw("by") || !AtKw("name", 1)) return false;
    Advance();
    Advance();
    return true;
  }

  QueryAst ParseSetIntersect() {
    QueryAst left = ParseQueryTerm();
    size_t links = 0;
    while (MatchKw("intersect")) {
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      bool all = MatchKw("all");
      if (!all) MatchKw("distinct");
      QueryAst right = ParseQueryTerm();
      const uint32_t ld = left.ast_depth;
      const uint32_t rd = right.ast_depth;
      QueryAst combined;
      combined.pos = p;
      combined.body = SetOpAst{
          all ? SetOpKind::IntersectAll : SetOpKind::Intersect,
          std::make_shared<QueryAst>(std::move(left)),
          std::make_shared<QueryAst>(std::move(right)),
          p,
      };
      FinalizeQuery(combined, ld, rd);
      left = std::move(combined);
    }
    return left;
  }

  // SELECT * FROM `from`, which has `depth`.
  QueryAst SelectAll(std::shared_ptr<TableRefAst> from, uint32_t depth, Position pos) {
    SelectAst sel;
    sel.pos = pos;
    SelectItemAst star;
    star.expr.kind = ExprKind::Star;
    star.expr.pos = pos;
    sel.items.push_back(std::move(star));
    sel.from = std::move(from);
    QueryAst query;
    query.pos = pos;
    query.body = std::move(sel);
    FinalizeQuery(query, depth, 0);
    return query;
  }

  QueryAst ParseQueryTerm() {
    if (MatchSym("(")) {
      const Position p = Peek().pos;
      QueryAst inner = ParseQuery();
      ExpectSym(")");
      if (inner.ctes.empty() && inner.order_by.empty() && !inner.limit && inner.offset == 0) return inner;
      const uint32_t inner_depth = inner.ast_depth;
      // Keep the inner CTEs, ORDER BY, LIMIT and OFFSET as their own query level:
      // an enclosing clause must not replace them.
      auto from = std::make_shared<TableRefAst>();
      from->kind = TableRefKind::Subquery;
      from->pos = p;
      from->alias = "__paren";
      from->parenthesized = true;
      from->subquery = std::make_shared<QueryAst>(std::move(inner));
      SetNesting(*from);
      return SelectAll(std::move(from), inner_depth, p);
    }
    if (AtKw("values")) return ParseValues();
    if (AtKw("table")) return ParseTableStatement();
    if (AtSummarize(0)) return ParseSummarize();
    if (AtKw("by") && AtKw("name", 1)) Fail(Peek().pos, "BY NAME is only supported after UNION [ALL]");
    return ParseSelect();
  }

  static SelectItemAst StarItem(Position pos) {
    SelectItemAst star;
    star.expr.kind = ExprKind::Star;
    star.expr.pos = pos;
    return star;
  }

  QueryAst ParseSummarize() {
    const Position p = Peek().pos;
    Advance();
    auto summary = std::make_shared<TableRefAst>();
    summary->kind = TableRefKind::Summary;
    summary->pos = p;
    if (AtQueryStart() || AtSym("(")) {
      summary->subquery = std::make_shared<QueryAst>(ParseQuery());
      summary->ast_depth = summary->subquery->ast_depth;
    } else {
      summary->left = ParseTablePrimary();
      summary->ast_depth = summary->left->ast_depth;
    }
    SetNesting(*summary);
    const auto depth = summary->ast_depth;
    return SelectAll(std::move(summary), depth, p);
  }

  // TABLE name is SELECT * FROM name.
  QueryAst ParseTableStatement() {
    SelectAst sel;
    sel.pos = Advance().pos;
    auto ref = std::make_shared<TableRefAst>();
    ref->pos = Peek().pos;
    ParseQualifiedName(ref->catalog, ref->schema, ref->name);
    sel.items.push_back(StarItem(sel.pos));
    sel.from = std::move(ref);
    QueryAst q;
    q.pos = sel.pos;
    q.body = std::move(sel);
    return q;
  }

  // EXCLUDE and REPLACE after a star, each with a parenthesized list or one entry.
  void ParseStarModifiers(SelectItemAst& item) {
    auto parse_list = [&](auto&& entry) {
      if (!MatchSym("(")) return entry();
      do { entry(); } while (MatchSym(","));
      ExpectSym(")");
    };
    std::unordered_set<std::string> listed;
    auto check_new = [&](Position pos, const std::string& qualifier, const std::string& name) {
      if (!listed.insert(detail::FoldAscii(qualifier) + '\0' + detail::FoldAscii(name)).second)
        Fail(pos, "column '" + name + "' is listed twice after *");
    };
    if (MatchKw("exclude")) {
      parse_list([&]() {
        auto col = Node(ExprKind::Column, Peek().pos);
        col.text = ParseIdent();
        if (MatchSym(".")) {
          col.qualifier = std::move(col.text);
          col.text = ParseIdent();
        }
        check_new(col.pos, col.qualifier, col.text);
        item.exclude.push_back(std::move(col));
      });
    }
    if (MatchKw("replace")) {
      parse_list([&]() {
        item.expr.args.push_back(ParseExpr());
        ExpectKw("as");
        const Position pos = Peek().pos;
        item.replace.push_back(ParseIdent());
        check_new(pos, "", item.replace.back());
      });
      FinalizeExpr(item.expr);
    }
  }

  QueryAst ParseValues() {
    const Position p = Peek().pos;
    ExpectKw("values");
    ValuesAst v;
    v.pos = p;
    do {
      ExpectSym("(");
      std::vector<ExprAst> row;
      do { row.push_back(ParseExpr()); } while (MatchSym(","));
      ExpectSym(")");
      v.rows.push_back(std::move(row));
    } while (MatchSym(","));
    QueryAst q;
    q.pos = p;
    q.body = std::move(v);
    SetNesting(q);
    return q;
  }

  QueryAst ParseSelect() {
    SelectAst sel;
    sel.pos = Peek().pos;
    // FROM may come first. Without a SELECT after it, every column is selected.
    if (MatchKw("from")) {
      sel.from = ParseFromClause();
      if (!AtKw("select")) {
        sel.items.push_back(StarItem(sel.pos));
        return ParseSelectClauses(std::move(sel));
      }
    }
    ExpectKw("select");
    if (MatchKw("distinct")) {
      if (MatchKw("on")) {
        ExpectSym("(");
        if (AtSym(")")) Fail(Peek().pos, "DISTINCT ON requires at least one expression");
        do { sel.distinct_on.push_back(ParseExpr()); } while (MatchSym(","));
        ExpectSym(")");
      } else {
        sel.distinct = true;
      }
    } else {
      MatchKw("all");
    }
    do {
      SelectItemAst item;
      const size_t start = Peek().begin;
      if (AtSym("*")) {
        item.expr.kind = ExprKind::Star;
        item.expr.pos = Advance().pos;
      } else {
        item.expr = ParseExpr();
      }
      const size_t end = tokens_[pos_ > 0 ? pos_ - 1 : 0].end;
      if (end >= start && end <= source_.size())
        item.expr.spelling = source_.substr(start, end - start);
      if (item.expr.kind == ExprKind::Star) ParseStarModifiers(item);
      else item.alias = ParseOptionalAlias();
      sel.items.push_back(std::move(item));
    } while (MatchSym(","));

    if (!sel.from && MatchKw("from")) sel.from = ParseFromClause();
    return ParseSelectClauses(std::move(sel));
  }

  // WHERE through QUALIFY.
  QueryAst ParseSelectClauses(SelectAst sel) {
    if (MatchKw("where")) sel.where = ParseExpr();
    if (MatchKw("group")) {
      ExpectKw("by");
      ParseGroupByClause(sel);
    }
    if (MatchKw("having")) sel.having = ParseExpr();
    if (MatchKw("window")) {
      size_t links = 0;
      do {
        CountChain(links, Peek().pos);
        NamedWindowAst nw;
        nw.pos = Peek().pos;
        nw.name = ParseIdent();
        ExpectKw("as");
        nw.spec = ParseWindowSpec();
        sel.windows.push_back(std::move(nw));
      } while (MatchSym(","));
    }
    if (MatchKw("qualify")) sel.qualify = ParseExpr();
    QueryAst q;
    q.pos = sel.pos;
    q.body = std::move(sel);
    SetNesting(q);
    return q;
  }

  static constexpr size_t kMaxGroupingSets = 1024;
  // A ROLLUP, CUBE or GROUPING SETS limits the number of sets, but a wide tuple
  // or a cross product copies its keys into every set, and a single key can be a
  // large expression. sql_max_grouping_nodes (sql/ast.h) caps the total
  // expression nodes a GROUP BY materializes; counting nodes, not keys, also
  // bounds one big key copied into many sets. Snapshot it once on the parsing
  // thread so a test that lowers it reaches the rejection with small inputs.
  const size_t max_grouping_nodes_ = sql_max_grouping_nodes;

  // The nodes in an expression, counting a subquery as many so a grouping key
  // that hides one is charged for it (subqueries in grouping sets are rejected
  // later, but the copy happens while parsing).
  static size_t KeyNodes(const ExprAst& e) {
    size_t n = e.subquery ? 256 : 1;
    for (const auto& a : e.args) n += KeyNodes(a);
    if (e.filter) n += KeyNodes(*e.filter);
    if (e.window) {
      for (const auto& part : e.window->partition_by) n += KeyNodes(part);
      for (const auto& ord : e.window->order_by) n += KeyNodes(ord.expr);
    }
    return n;
  }

  // Parses one item inside ROLLUP(...), CUBE(...), or GROUPING SETS(...):
  // (), (e1, e2, ...), or a single expression (including parenthesized expressions like (a + 1) * 2).
  std::vector<ExprAst> ParseGroupingTuple() {
    if (AtSym("(") && !AtKw("select", 1) && !AtKw("with", 1)) {  // A subquery is one expression, and the planner refuses it.
      if (AtSym(")", 1)) {
        Advance();
        Advance();
        return {};
      }
      const size_t saved = pos_;
      const size_t saved_params = param_count_;
      const bool saved_qmark = seen_qmark_;
      const bool saved_numbered = seen_numbered_;
      const size_t saved_limits = limit_params_.size();
      Advance();  // '('
      ExprAst first = ParseExpr();
      if (MatchSym(",")) {
        std::vector<ExprAst> elems;
        elems.push_back(std::move(first));
        do { elems.push_back(ParseExpr()); } while (MatchSym(","));
        ExpectSym(")");
        return elems;
      }
      if (MatchSym(")") && (AtSym(",") || AtSym(")"))) {
        return {std::move(first)};
      }
      // Parenthesized expression continues (e.g. (a + 1) * 2): rewind and parse as one expr.
      pos_ = saved;
      param_count_ = saved_params;
      seen_qmark_ = saved_qmark;
      seen_numbered_ = saved_numbered;
      limit_params_.resize(saved_limits);
    }
    return {ParseExpr()};
  }

  size_t grouping_nodes_ = 0;
  void CountGroupingKeys(const std::vector<ExprAst>& keys, const Position& p) {
    for (const auto& key : keys) grouping_nodes_ += KeyNodes(key);
    if (grouping_nodes_ > max_grouping_nodes_) Fail(p, "GROUP BY expands to too many grouping keys");
  }

  std::vector<std::vector<ExprAst>> ParseGroupingElement(bool& has_sets) {
    DepthGuard guard(depth_, Peek().pos);
    const Position p = Peek().pos;
    if ((AtKw("rollup") || AtKw("cube")) && AtSym("(", 1)) {
      const bool is_cube = AtKw("cube");
      has_sets = true;
      Advance();
      ExpectSym("(");
      if (AtSym(")")) Fail(p, std::string(is_cube ? "CUBE" : "ROLLUP") + " requires at least one expression");
      std::vector<std::vector<ExprAst>> elems;
      do { elems.push_back(ParseGroupingTuple()); } while (MatchSym(","));
      ExpectSym(")");
      std::vector<std::vector<ExprAst>> out;
      if (!is_cube) {
        if (elems.size() + 1 > kMaxGroupingSets) {
          Fail(p, "ROLLUP exceeds maximum grouping sets limit (1024)");
        }
        out.reserve(elems.size() + 1);
        for (size_t k = elems.size() + 1; k-- > 0;) {
          std::vector<ExprAst> gs;
          for (size_t i = 0; i < k; ++i) {
            gs.insert(gs.end(), elems[i].begin(), elems[i].end());
          }
          CountGroupingKeys(gs, p);
          out.push_back(std::move(gs));
        }
      } else {
        if (elems.size() > 10) Fail(p, "CUBE exceeds maximum grouping sets limit (1024)");
        const size_t total = size_t{1} << elems.size();
        out.reserve(total);
        for (size_t mask = total; mask-- > 0;) {
          std::vector<ExprAst> gs;
          for (size_t i = 0; i < elems.size(); ++i) {
            if ((mask >> (elems.size() - 1 - i)) & 1u) {
              gs.insert(gs.end(), elems[i].begin(), elems[i].end());
            }
          }
          CountGroupingKeys(gs, p);
          out.push_back(std::move(gs));
        }
      }
      return out;
    }
    if (AtKw("grouping") && AtKw("sets", 1) && AtSym("(", 2)) {
      has_sets = true;
      Advance();
      Advance();
      ExpectSym("(");
      if (AtSym(")")) Fail(p, "GROUPING SETS requires at least one grouping set");
      std::vector<std::vector<ExprAst>> out;
      do {
        if (((AtKw("rollup") || AtKw("cube")) && AtSym("(", 1)) || (AtKw("grouping") && AtKw("sets", 1) && AtSym("(", 2))) {
          auto child = ParseGroupingElement(has_sets);
          if (out.size() + child.size() > kMaxGroupingSets) {
            Fail(p, "GROUPING SETS exceeds maximum grouping sets limit (1024)");
          }
          for (auto& s : child) out.push_back(std::move(s));
        } else {
          if (out.size() + 1 > kMaxGroupingSets) {
            Fail(p, "GROUPING SETS exceeds maximum grouping sets limit (1024)");
          }
          out.push_back(ParseGroupingTuple());
          CountGroupingKeys(out.back(), p);
        }
      } while (MatchSym(","));
      ExpectSym(")");
      return out;
    }
    if (AtSym("(") && AtSym(")", 1)) {
      has_sets = true;
      Advance();
      Advance();
      return {{}};
    }
    return {{ParseExpr()}};
  }

  void ParseGroupByClause(SelectAst& sel) {
    const Position p = Peek().pos;
    if (MatchKw("all")) {
      if (AtSym(",")) Fail(Peek().pos, "GROUP BY ALL cannot be combined with other GROUP BY expressions");
      sel.group_by_all = true;
      return;
    }
    bool has_sets = false;
    std::vector<std::vector<std::vector<ExprAst>>> elements;
    do {
      if (AtKw("all")) Fail(Peek().pos, "GROUP BY ALL cannot be combined with other GROUP BY expressions");
      elements.push_back(ParseGroupingElement(has_sets));
    } while (MatchSym(","));
    if (!has_sets) {
      sel.group_by.reserve(elements.size());
      for (auto& el : elements) sel.group_by.push_back(std::move(el[0][0]));
      return;
    }
    std::vector<std::vector<ExprAst>> product = {{}};
    for (const auto& el : elements) {
      if (el.size() > 0 && product.size() > kMaxGroupingSets / el.size()) {
        Fail(p, "GROUP BY exceeds maximum grouping sets limit (1024)");
      }
      std::vector<std::vector<ExprAst>> next;
      next.reserve(product.size() * el.size());
      for (const auto& lhs : product) {
        for (const auto& rhs : el) {
          std::vector<ExprAst> combined = lhs;
          combined.insert(combined.end(), rhs.begin(), rhs.end());
          CountGroupingKeys(combined, p);
          next.push_back(std::move(combined));
        }
      }
      product = std::move(next);
    }
    sel.grouping_sets = std::move(product);
  }

  // ALL on its own, not a column of a table called "all" or an expression.
  bool AtOrderByAll() const {
    return AtKw("all") && (Peek(1).kind == TokKind::Eof || AtSym(")", 1) || AtSym(",", 1) || AtSym(";", 1) ||
                           AtKw("asc", 1) || AtKw("desc", 1) || AtKw("nulls", 1) || AtKw("limit", 1) ||
                           AtKw("offset", 1) || AtKw("fetch", 1));
  }

  void ParseOrderLimitOffset(QueryAst& q) {
    if (MatchKw("order")) {
      ExpectKw("by");
      const bool all = AtOrderByAll();
      do {
        OrderAst ord;
        if (all || AtOrderByAll()) {
          if (!q.order_by.empty()) Fail(Peek().pos, "ORDER BY ALL cannot be combined with other expressions");
          ord.expr.kind = ExprKind::Star;
          ord.expr.pos = Advance().pos;
        } else {
          ord.expr = ParseExpr();
        }
        if (MatchKw("desc")) ord.descending = true;
        else MatchKw("asc");
        if (MatchKw("nulls")) {
          if (MatchKw("first")) ord.nulls_first = true;
          else if (MatchKw("last")) ord.nulls_first = false;
          else Fail(Peek().pos, "expected FIRST or LAST after NULLS");
        }
        q.order_by.push_back(std::move(ord));
      } while (MatchSym(","));
    }
    // Nothing if it is a parameter that has no value, or NULL.
    auto parse_nonneg_u64 = [&](const char* clause) -> std::optional<uint64_t> {
      const auto& t = Peek();
      if (t.kind == TokKind::Param) {
        const auto pos = t.pos;
        const auto index = TakeParam();
        if (limits_) return limits_->at(static_cast<size_t>(index) - 1);
        limit_params_.push_back({index, pos, clause});
        return {};
      }
      if (t.kind != TokKind::Number || t.is_float || !t.folded.empty())
        Fail(t.pos, "expected nonnegative integer for LIMIT/OFFSET");
      uint64_t v = 0;
      auto [end, ec] = std::from_chars(t.text.data(), t.text.data() + t.text.size(), v);
      if (ec != std::errc{} || end != t.text.data() + t.text.size())
        Fail(t.pos, "invalid LIMIT/OFFSET count: " + t.text);
      Advance();
      return v;
    };
    bool seen_limit = false, seen_offset = false;
    for (int i = 0; i < 2; ++i) {
      if (!seen_limit && MatchKw("limit")) {
        seen_limit = true;
        if (MatchKw("all")) { q.limit = std::nullopt; }
        else { q.limit = parse_nonneg_u64("LIMIT"); }
      } else if (!seen_offset && MatchKw("offset")) {
        seen_offset = true;
        q.offset = parse_nonneg_u64("OFFSET").value_or(0);
        MatchKw("rows") || MatchKw("row");
      } else if (!seen_limit && MatchKw("fetch")) {
        seen_limit = true;
        if (!MatchKw("first") && !MatchKw("next"))
          Fail(Peek().pos, "expected FIRST or NEXT after FETCH");
        q.limit = parse_nonneg_u64("FETCH");
        if (!MatchKw("rows") && !MatchKw("row")) Fail(Peek().pos, "expected ROW or ROWS in FETCH");
        ExpectKw("only");
      } else {
        break;
      }
    }
  }

  // Explicit JOIN binds tighter than comma joins (SQL standard).
  std::shared_ptr<TableRefAst> ParseFromClause() {
    auto left = ParseJoinedTable();
    size_t links = 0;
    while (MatchSym(",")) {
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      auto right = ParseJoinedTable();
      auto j = std::make_shared<TableRefAst>();
      j->kind = TableRefKind::Join;
      j->pos = p;
      j->join_type = JoinType::Cross;
      j->comma_join = true;
      j->left = std::move(left);
      j->right = std::move(right);
      FinalizeJoin(*j);
      left = std::move(j);
    }
    return left;
  }

  // One table and the joins after it. The caller may have read the table already.
  std::shared_ptr<TableRefAst> ParseJoinedTable(std::shared_ptr<TableRefAst> left = nullptr) {
    if (!left) left = ParseTablePrimary();
    size_t links = 0;
    for (;;) {
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      std::optional<JoinType> jt;
      const bool natural = MatchKw("natural");
      if (AtAsofOrPositionalJoin() && (natural || AtKw("positional")))
        Fail(p, natural ? "NATURAL cannot stand before " + detail::FoldAscii(Peek().text) + " joins" : "POSITIONAL JOIN is not supported", natural ? ErrorCode::Invalid : ErrorCode::NotImplemented);
      const bool asof = AtAsofOrPositionalJoin() && MatchKw("asof");
      if (asof && (AtKw("right") || AtKw("full")))
        Fail(p, "ASOF RIGHT JOIN and ASOF FULL JOIN are not supported", ErrorCode::NotImplemented);
      if (!natural && MatchKw("cross")) {
        ExpectKw("join");
        jt = JoinType::Cross;
      } else if (MatchKw("inner")) {
        ExpectKw("join");
        jt = JoinType::Inner;
      } else if (MatchKw("join")) {
        jt = JoinType::Inner;
      } else if (MatchKw("left")) {
        if (MatchKw("semi")) { ExpectKw("join"); jt = JoinType::LeftSemi; }
        else if (MatchKw("anti")) { ExpectKw("join"); jt = JoinType::LeftAnti; }
        else { MatchKw("outer"); ExpectKw("join"); jt = JoinType::Left; }
      } else if (MatchKw("right")) {
        if (MatchKw("semi")) { ExpectKw("join"); jt = JoinType::RightSemi; }
        else if (MatchKw("anti")) { ExpectKw("join"); jt = JoinType::RightAnti; }
        else { MatchKw("outer"); ExpectKw("join"); jt = JoinType::Right; }
      } else if (MatchKw("full")) {
        MatchKw("outer");
        ExpectKw("join");
        jt = JoinType::Full;
      } else if (MatchKw("semi")) {
        ExpectKw("join");
        jt = JoinType::LeftSemi;
      } else if (MatchKw("anti")) {
        ExpectKw("join");
        jt = JoinType::LeftAnti;
      } else if (natural) {
        Fail(Peek().pos, "expected JOIN after NATURAL");
      } else {
        break;
      }
      auto right = ParseTablePrimary();
      // In a JOIN b JOIN c ON ... ON ..., the first condition joins b and c, and the last joins a to them.
      if (*jt != JoinType::Cross && !natural && !AtKw("on") && !AtKw("using")) {
        DepthGuard guard(depth_, Peek().pos);
        right = ParseJoinedTable(std::move(right));
      }
      auto j = std::make_shared<TableRefAst>();
      j->kind = TableRefKind::Join;
      j->pos = p;
      j->join_type = *jt;
      j->left = std::move(left);
      j->right = std::move(right);
      j->natural = natural;
      j->asof = asof;
      if (*jt != JoinType::Cross && !natural) {
        if (MatchKw("on")) {
          j->on = ParseExpr();
        } else if (MatchKw("using")) {
          j->using_cols = ParseColumnAliasList();
        } else {
          Fail(Peek().pos, "JOIN requires ON or USING clause");
        }
      }
      FinalizeJoin(*j);
      left = std::move(j);
    }
    return left;
  }

  // Whether an expression names a column, or could in a subquery.
  static bool CanReadColumns(const ExprAst& ast) {
    detail::CheckStack(ast.nesting);
    return ast.kind == ExprKind::Column || ast.subquery || std::ranges::any_of(ast.args, CanReadColumns);
  }

  std::shared_ptr<TableRefAst> ParseTablePrimary() {
    DepthGuard guard(depth_, Peek().pos);
    const Position p = Peek().pos;
    // LATERAL makes no difference to unnest, range and generate_series.
    const bool lateral = AtKw("lateral") && (AtSym("(", 1) || ((AtKw("unnest", 1) || AtKw("range", 1) || AtKw("generate_series", 1)) && AtSym("(", 2)));
    if (lateral) Advance();
    if (MatchSym("(")) {
      if (lateral || AtQueryStart() || (AtSym("(") && LookaheadIsParenthesizedQuery())) {
        auto sub = std::make_shared<QueryAst>(ParseQuery());
        ExpectSym(")");
        auto ref = std::make_shared<TableRefAst>();
        ref->kind = TableRefKind::Subquery;
        ref->pos = p;
        ref->subquery = std::move(sub);
        ref->lateral = lateral;
        SetNesting(*ref);
        ref->alias = ParseOptionalTableAlias();
        if (AtSym("(")) ref->column_aliases = ParseColumnAliasList();
        return ref;
      }
      // Parenthesized join tree: FROM (a JOIN b ON ...) or FROM ((SELECT ...) a JOIN b ON ...)
      auto inner = ParseFromClause();
      ExpectSym(")");
      if (inner->kind != TableRefKind::Join || inner->comma_join) return inner;
      auto alias = ParseOptionalTableAlias();
      if (alias.empty()) return inner;
      // With an alias the join is one table: (a JOIN b ON ...) AS q is (SELECT * FROM a JOIN b ON ...) AS q.
      const auto depth = inner->ast_depth;
      auto ref = std::make_shared<TableRefAst>();
      ref->kind = TableRefKind::Subquery;
      ref->pos = p;
      ref->subquery = std::make_shared<QueryAst>(SelectAll(std::move(inner), depth, p));
      SetNesting(*ref);
      ref->alias = std::move(alias);
      if (AtSym("(")) ref->column_aliases = ParseColumnAliasList();
      return ref;
    }
    // DuckDB-style Parquet file, directory, or glob literal: FROM 'data/*.parquet' [AS alias]
    if (Peek().kind == TokKind::String) {
      auto ref = std::make_shared<TableRefAst>();
      ref->kind = TableRefKind::TableFunc;
      ref->pos = p;
      ref->name = "read_parquet";
      auto arg = Node(ExprKind::String, p);
      arg.text = Advance().text;
      ref->func_args.push_back(std::move(arg));
      ref->alias = ParseOptionalTableAlias();
      if (AtSym("(")) ref->column_aliases = ParseColumnAliasList();
      return ref;
    }
    // Table function or table name
    std::string c, s, n;
    ParseQualifiedName(c, s, n);
    // Parentheses right after a name are always a call, also if a table has that name. Names for the
    // columns of a table come after an alias.
    if (AtSym("(")) {
      auto ref = std::make_shared<TableRefAst>();
      ref->kind = TableRefKind::TableFunc;
      ref->pos = p;
      ref->catalog = std::move(c);
      ref->schema = std::move(s);
      ref->name = detail::FoldAscii(n);
      ExpectSym("(");
      if (!AtSym(")")) {
        do {
          const auto pos = Peek().pos;
          if (auto name = ParseArgumentName(ref->name == "read_parquet"); !name.empty()) {
            ref->arg_names.resize(ref->func_args.size());
            ref->arg_names.push_back({std::move(name), pos});
          } else if (!ref->arg_names.empty()) {
            Fail(pos, "an argument without a name cannot follow one with a name");
          }
          ref->func_args.push_back(ParseExpr());
        } while (MatchSym(","));
        SetNesting(*ref);
      }
      ExpectSym(")");
      const auto reads = [](const ExprAst& arg) { return CanReadColumns(arg) && !IsStandaloneExpr(arg, true); };
      const bool numbered = AtKw("with") && AtKw("ordinality", 1);
      if ((ref->name == "range" || ref->name == "generate_series") && ref->arg_names.empty() && (numbered || std::ranges::any_of(ref->func_args, reads))) {
        // FROM t, range(t.n) is FROM t, unnest(range(t.n)). Without columns it is a table of its own, except to number it.
        auto list = Node(ExprKind::Call, p);
        list.text = "__" + ref->name;  // Here a step of zero is an error, see BindSeriesList.
        list.args = std::move(ref->func_args);
        FinalizeExpr(list);
        ref->func_args.clear();
        ref->func_args.push_back(std::move(list));
        ref->series = std::exchange(ref->name, "unnest");
        SetNesting(*ref);
      }
      ref->lateral = ref->name == "unnest" && std::ranges::any_of(ref->func_args, CanReadColumns);
      if (numbered) {
        if (ref->name != "unnest") Fail(Peek().pos, "WITH ORDINALITY is supported only after unnest(...), range(...) and generate_series(...)", ErrorCode::NotImplemented);
        Advance();
        Advance();
        ref->with_ordinality = true;
      }
      ref->alias = ParseOptionalTableAlias();
      if (AtSym("(")) ref->column_aliases = ParseColumnAliasList();
      return ref;
    }
    auto ref = std::make_shared<TableRefAst>();
    ref->kind = TableRefKind::Table;
    ref->pos = p;
    ref->catalog = std::move(c);
    ref->schema = std::move(s);
    ref->name = std::move(n);
    // AT is also a name: FROM t at, and FROM t at (version) has a name for a column.
    const auto parse_version = [&] {
      if (!ref->at.empty() || !AtKw("at") || !AtSym("(", 1) || !AtSym("=>", 3)) return;
      Advance();
      Advance();
      ref->at_time = AtKw("timestamp");
      if (!ref->at_time && !AtKw("version")) Fail(Peek().pos, "AT takes VERSION => or TIMESTAMP =>, not " + Peek().text);
      Advance();
      Advance();
      ref->at.push_back(ParseExpr());
      SetNesting(*ref);
      ExpectSym(")");
    };
    parse_version();
    ref->alias = ParseOptionalTableAlias();
    if (AtSym("(")) ref->column_aliases = ParseColumnAliasList();
    parse_version();  // DuckDB has it here.
    return ref;
  }

  bool LookaheadIsQuery() const {
    size_t k = 0;
    while (AtSym("(", k)) ++k;
    return AtQueryStart(k);
  }

  bool AtQueryStart(size_t k = 0) const {
    return AtKw("select", k) || AtKw("with", k) || AtKw("values", k) || AtFromFirst(k) || AtTableStatement(k) || AtSummarize(k);
  }

  // Whether token k is an operator or starts a join or alias, so that the word before it
  // is a column or table called "from" or "table".
  bool AtContinuation(size_t k) const {
    const auto& words = detail::MadeOnce([] { return std::unordered_set<std::string_view>{
        "and", "or", "not", "is", "isnull", "notnull", "in", "like", "ilike", "between", "similar", "as",
        "join", "inner", "left", "right", "full", "cross", "semi", "anti", "natural",
    }; });
    return Peek(k).kind == TokKind::Ident && words.count(Peek(k).folded) > 0;
  }

  // FROM and a table, a file, or a parenthesis.
  bool AtFromFirst(size_t k) const {
    if (!AtKw("from", k) || AtContinuation(k + 1)) return false;
    const auto kind = Peek(k + 1).kind;
    return kind == TokKind::Ident || kind == TokKind::QuotedIdent || kind == TokKind::String || AtSym("(", k + 1);
  }

  // SUMMARIZE and a table, a file or a query, where a column or table could also have this name.
  bool AtSummarize(size_t k) const {
    if (!AtKw("summarize", k) || AtContinuation(k + 1)) return false;
    if ((AtKw("at", k + 1) && AtKw("time", k + 2)) || AtAsofOrPositionalJoin(k + 1)) return false;
    const auto kind = Peek(k + 1).kind;
    return kind == TokKind::Ident || kind == TokKind::QuotedIdent || kind == TokKind::String || AtSym("(", k + 1);
  }

  // TABLE name, where an expression or a table reference could also start with a column
  // or table called "table": only the end of the query or a trailing clause may follow.
  bool AtTableStatement(size_t k) const {
    if (!AtKw("table", k) || AtContinuation(k + 1)) return false;
    auto is_name = [&](size_t i) { return Peek(i).kind == TokKind::Ident || Peek(i).kind == TokKind::QuotedIdent; };
    if (!is_name(++k)) return false;
    while (AtSym(".", k + 1) && is_name(k + 2)) k += 2;
    ++k;
    return Peek(k).kind == TokKind::Eof || AtSym(")", k) || AtSym(";", k) || AtKw("order", k) || AtKw("limit", k) ||
           AtKw("offset", k) || AtKw("fetch", k) || AtKw("union", k) || AtKw("intersect", k) || AtKw("except", k);
  }

  // Called right after consuming '(' when AtSym("(") is true, to distinguish a
  // parenthesized query like ((SELECT 1) UNION (SELECT 2)) from a parenthesized
  // expression, tuple, or IN-list whose first element is a scalar subquery like
  // ((SELECT 1), b) or ((SELECT 1) + 2), and from a join like ((SELECT 1) t JOIN u ON ...).
  bool LookaheadIsParenthesizedQuery() const {
    size_t k = 0;
    while (AtSym("(", k)) ++k;
    if (k == 0 || !AtQueryStart(k)) return false;
    auto is_query_continuation = [&](size_t idx) {
      return AtSym(")", idx) || AtKw("union", idx) || AtKw("except", idx) ||
             AtKw("intersect", idx) || AtKw("order", idx) || AtKw("limit", idx) ||
             AtKw("offset", idx) || AtKw("fetch", idx);
    };
    size_t depth = k;
    size_t remaining_open = k;
    for (size_t i = k; pos_ + i < tokens_.size(); ++i) {
      if (AtSym("(", i)) {
        ++depth;
      } else if (AtSym(")", i)) {
        --depth;
        if (depth < remaining_open) {
          remaining_open = depth;
          if (!is_query_continuation(i + 1)) return false;
          if (remaining_open == 0) return true;
        }
      }
    }
    return false;
  }

  // value IN list, where the list does not stand in parentheses.
  QUIXOTE_OWN_FRAME ExprAst InListValue(ExprAst value, ExprAst list, bool negated, Position p) {
    auto in = Node(ExprKind::Call, p, "__in_list");
    Finish(in, std::move(list), std::move(value));
    if (!negated) return in;
    auto out = Node(ExprKind::Unary, p, "not");
    Finish(out, std::move(in));
    return out;
  }
  // value op ANY(list) or value op ALL(list).
  QUIXOTE_OWN_FRAME ExprAst CompareWithList(ExprAst value, std::string op, bool all, ExprAst list, Position p) {
    auto compare = Node(ExprKind::Call, p, all ? "__compare_all" : "__compare_any");
    compare.extra = std::move(op);
    Finish(compare, std::move(list), std::move(value));
    return compare;
  }

  ExprAst ExpandTupleEquality(ExprAst lhs, ExprAst rhs, Position p) {
    if (lhs.kind == ExprKind::Tuple && rhs.kind == ExprKind::Tuple &&
        lhs.args.size() == rhs.args.size() && !lhs.args.empty()) {
      std::vector<ExprAst> terms;
      terms.reserve(lhs.args.size());
      for (size_t i = 0; i < lhs.args.size(); ++i) {
        terms.push_back(ExpandTupleEquality(std::move(lhs.args[i]), std::move(rhs.args[i]), p));
      }
      // Always in halves. CombineTerms() chains a few terms, which adds a level for each of them to a first value that
      // may be deep already.
      auto build = [&](auto& self, size_t lo, size_t hi) -> ExprAst {
        if (lo + 1 == hi) return std::move(terms[lo]);
        const size_t mid = lo + (hi - lo) / 2;
        ExprAst both;
        both.kind = ExprKind::Binary;
        both.pos = p;
        both.text = "and";
        SetArgs(both, self(self, lo, mid), self(self, mid, hi));
        FinalizeExpr(both);
        return both;
      };
      return build(build, 0, terms.size());
    }
    auto eq = Node(ExprKind::Binary, p, "=");
    Finish(eq, std::move(lhs), std::move(rhs));
    return eq;
  }

  // Expressions (Pratt precedence climbing)
  ExprAst ParseExpr() { return ParseOr(); }

  ExprAst ParseOr() { return ParseTerms("or", &Parser::ParseAnd); }
  ExprAst ParseAnd() { return ParseTerms("and", &Parser::ParseNot); }

  ExprAst ParseTerms(const char* op, ExprAst (Parser::*parse_term)()) {
    auto left = (this->*parse_term)();
    // A chain nests to the left. Tools write filters with thousands of terms, so a long one
    // is balanced instead.
    std::vector<ExprAst> more;
    for (size_t links = 0; MatchKw(op); ++links) {
      const Position p = Peek().pos;
      auto right = (this->*parse_term)();
      if (links == kMaxNestedTerms) more.push_back(std::move(left));
      if (links >= kMaxNestedTerms) {
        more.push_back(std::move(right));
        continue;
      }
      auto e = Node(ExprKind::Binary, p, op);
      Finish(e, std::move(left), std::move(right));
      left = std::move(e);
    }
    if (!more.empty()) left = CombineTerms(op, std::move(more));
    return left;  // The only return, so nothing is moved.
  }

  ExprAst ParseNot() {
    if (AtKw("not")) {
      const Position p = Advance().pos;
      ExprAst operand;
      if (AtKw("exists")) {
        operand = ParseComparison();
        // NOT EXISTS is a single Exists node with flag=true, unless an operator follows the
        // subquery: NOT EXISTS (...) IS NULL negates the IS NULL.
        if (operand.kind == ExprKind::Exists) {
          operand.flag = !operand.flag;
          return operand;
        }
      } else {
        DepthGuard guard(depth_, p);
        operand = ParseNot();
      }
      auto e = Node(ExprKind::Unary, p, "not");
      Finish(e, std::move(operand));
      return e;
    }
    return ParseComparison();
  }

  ExprAst ParseComparison(bool before_is = false) {
    auto left = ParsePattern();
    size_t links = 0;
    for (;;) {
      if (before_is && (AtKw("is") || AtKw("isnull") || AtKw("notnull"))) break;
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      if (MatchKw("isnull") || MatchKw("notnull")) {
        auto e = Node(ExprKind::IsNull, p);
        e.flag = tokens_[pos_ - 1].folded == "notnull";
        Finish(e, std::move(left));
        left = std::move(e);
        continue;
      }
      if (MatchKw("is")) {
        const bool neg = MatchKw("not");
        // A condition that is neither true nor false is null.
        if (MatchKw("null") || MatchKw("unknown")) {
          auto e = Node(ExprKind::IsNull, p);
          e.flag = neg;
          Finish(e, std::move(left));
          left = std::move(e);
          continue;
        }
        if (MatchKw("true") || MatchKw("false")) {
          const bool expected = tokens_[pos_ - 1].folded == "true";
          auto e = Node(ExprKind::IsBool, p);
          e.flag = neg;
          e.flag2 = expected;
          Finish(e, std::move(left));
          left = std::move(e);
          continue;
        }
        if (MatchKw("distinct")) {
          ExpectKw("from");
          auto e = Node(ExprKind::Binary, p, neg ? "is_not_distinct_from" : "is_distinct_from");
          // The right side takes a comparison with it: a IS DISTINCT FROM (b = c).
          Finish(e, std::move(left), ParseComparison(true));
          left = std::move(e);
          continue;
        }
        Fail(Peek().pos, "expected NULL, UNKNOWN, TRUE, FALSE, or DISTINCT FROM after IS");
      }

      const bool negated = AtKw("not") &&
                           (AtKw("in", 1) || AtKw("between", 1) || AtKw("like", 1) || AtKw("ilike", 1));
      if (negated) Advance();

      if (MatchKw("between")) {
        const bool sym = MatchKw("symmetric");
        auto low = ParsePattern();
        ExpectKw("and");
        auto high = ParsePattern();
        auto e = Node(ExprKind::Between, p);
        e.flag = negated;
        e.flag2 = sym;
        Finish(e, std::move(left), std::move(low), std::move(high));
        left = std::move(e);
        continue;
      }
      if (MatchKw("like") || MatchKw("ilike")) {
        const bool ilike = tokens_[pos_ - 1].folded == "ilike";
        auto pat = ParsePattern();
        std::string esc;
        if (MatchKw("escape")) {
          if (Peek().kind != TokKind::String) Fail(Peek().pos, "ESCAPE requires a string literal");
          esc = Advance().text;
        }
        auto e = Node(ExprKind::Like, p);
        e.flag = negated;
        e.flag2 = ilike;
        e.extra = std::move(esc);
        Finish(e, std::move(left), std::move(pat));
        left = std::move(e);
        continue;
      }
      if (MatchKw("in")) {
        if (!AtSym("(")) {
          left = InListValue(std::move(left), ParsePattern(), negated, p);
          continue;
        }
        ExpectSym("(");
        if (AtQueryStart() || (AtSym("(") && LookaheadIsParenthesizedQuery())) {
          auto sub = std::make_shared<QueryAst>(ParseQuery());
          ExpectSym(")");
          auto e = Node(ExprKind::InSubquery, p);
          e.flag = negated;
          SetArgs(e, std::move(left));
          e.subquery = std::move(sub);
          FinalizeExpr(e);
          left = std::move(e);
        } else {
          auto e = Node(ExprKind::InList, p);
          e.flag = negated;
          e.args.push_back(std::move(left));
          if (!AtSym(")")) {
            do { e.args.push_back(ParseExpr()); } while (MatchSym(","));
          }
          ExpectSym(")");
          FinalizeExpr(e);
          left = std::move(e);
        }
        continue;
      }
      if (AtSym("=") || AtSym("!=") || AtSym("<>") || AtSym("<") || AtSym("<=") || AtSym(">") || AtSym(">=")) {
        std::string op = Advance().text;
        if (op == "<>") op = "!=";
        if ((AtKw("any") || AtKw("some") || AtKw("all")) && AtSym("(", 1)) {
          const bool is_all = AtKw("all");
          Advance();
          ExpectSym("(");
          if (AtQueryStart() || (AtSym("(") && LookaheadIsParenthesizedQuery())) {
            auto sub = std::make_shared<QueryAst>(ParseQuery());
            ExpectSym(")");
            auto e = Node(ExprKind::QuantifiedSubquery, p, std::move(op));
            e.flag = is_all;
            SetArgs(e, std::move(left));
            e.subquery = std::move(sub);
            FinalizeExpr(e);
            left = std::move(e);
            continue;
          }
          auto list = ParseExpr();
          if (AtSym(",")) Fail(Peek().pos, "ANY, SOME and ALL take a subquery or one list, as in ANY([1, 2])");
          ExpectSym(")");
          left = CompareWithList(std::move(left), std::move(op), is_all, std::move(list), p);
          continue;
        }
        auto rhs = ParsePattern();
        if ((op == "=" || op == "!=") &&
            left.kind == ExprKind::Tuple && rhs.kind == ExprKind::Tuple &&
            left.args.size() == rhs.args.size() && !left.args.empty()) {
          ExprAst conj = ExpandTupleEquality(std::move(left), std::move(rhs), p);
          if (op == "!=") {
            auto neg_ast = Node(ExprKind::Unary, p, "not");
            Finish(neg_ast, std::move(conj));
            conj = std::move(neg_ast);
          }
          left = std::move(conj);
          continue;
        }
        auto e = Node(ExprKind::Binary, p, std::move(op));
        Finish(e, std::move(left), std::move(rhs));
        left = std::move(e);
        continue;
      }
      break;
    }
    return left;
  }

  ExprAst ParsePattern() {
    auto left = ParseConcat();
    size_t links = 0;
    for (;;) {
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      const bool negated = AtKw("not") && AtKw("similar", 1) && AtKw("to", 2);
      if (negated) Advance();
      if (AtKw("similar") && AtKw("to", 1)) {
        Advance();
        Advance();
        auto pat = ParseConcat();
        const Position ep = Peek().pos;
        if (MatchKw("escape")) {
          Fail(ep, "ESCAPE is not supported with SIMILAR TO", ErrorCode::NotImplemented);
        }
        auto e = Node(ExprKind::Binary, p, negated ? "not_similar_to" : "similar_to");
        Finish(e, std::move(left), std::move(pat));
        left = std::move(e);
        continue;
      }
      if (AtSym("~") || AtSym("!~") || AtSym("~*") || AtSym("!~*")) {
        std::string op = Advance().text;
        auto e = Node(ExprKind::Binary, p, std::move(op));
        Finish(e, std::move(left), ParseConcat());
        left = std::move(e);
        continue;
      }
      break;
    }
    return left;
  }

  // Parses an operator and its right side, and makes left the result.
  QUIXOTE_OWN_FRAME void ParseOperation(ExprAst& left, ExprAst (Parser::*right)()) {
    const auto& token = Advance();
    auto e = Node(ExprKind::Binary, token.pos, token.text == "**" ? "^" : token.text);
    Finish(e, std::move(left), (this->*right)());
    left = std::move(e);
  }

  ExprAst ParseConcat() {
    auto left = ParseBits();
    for (size_t links = 0; AtSym("||") || AtSym("&&") || AtSym("@>") || AtSym("<@");) {
      CountChain(links, Peek().pos);
      if (AtSym("||")) {
        ParseOperation(left, &Parser::ParseBits);
        continue;
      }
      const auto& token = Advance();
      auto call = Node(ExprKind::Call, token.pos, token.text == "&&" ? "list_has_any" : "list_has_all");
      auto right = ParseBits();
      if (token.text == "<@") std::swap(left, right);
      Finish(call, std::move(left), std::move(right));
      left = std::move(call);
    }
    return left;
  }

  // As in DuckDB and PostgreSQL, these bind alike, from the left, and weaker than +.
  ExprAst ParseBits() {
    auto left = ParseAdd();
    for (size_t links = 0; AtSym("&") || AtSym("|") || AtSym("<<") || AtSym(">>");) {
      CountChain(links, Peek().pos);
      ParseOperation(left, &Parser::ParseAdd);
    }
    return left;
  }

  ExprAst ParseAdd() {
    auto left = ParseMul();
    size_t links = 0;
    while (AtSym("+") || AtSym("-")) {
      CountChain(links, Peek().pos);
      const Position p = Peek().pos;
      std::string op = Advance().text;
      auto right = ParseMul();
      if (left.kind == ExprKind::Interval && !left.args.empty() && op == "+" && right.kind != ExprKind::Interval) std::swap(left, right);
      left = AddTerm(std::move(left), std::move(op), std::move(right), p);
    }
    return left;
  }

  // left + right or left - right. The parts of INTERVAL '1 year 2 months' apply in turn.
  ExprAst AddTerm(ExprAst left, std::string op, ExprAst right, Position p) {
    const bool both = left.kind == ExprKind::Interval && right.kind == ExprKind::Interval;
    if (left.kind == ExprKind::Interval && op == "+" && !both) std::swap(left, right);
    if (right.kind == ExprKind::Interval && !right.args.empty() && !both) {
      for (auto& part : right.args) left = AddTerm(std::move(left), op, std::move(part), p);
      return left;
    }
    auto e = Node(ExprKind::Binary, p, std::move(op));
    Finish(e, std::move(left), std::move(right));
    return e;
  }

  ExprAst ParseMul() {
    auto left = ParsePower();
    for (size_t links = 0; AtSym("*") || AtSym("/") || AtSym("//") || AtSym("%");) {
      CountChain(links, Peek().pos);
      ParseOperation(left, &Parser::ParsePower);
    }
    return left;
  }

  // From the left, and weaker than a sign: -3 ^ 2 is 9 and 2 ^ 3 ^ 2 is 64.
  ExprAst ParsePower() {
    auto left = ParseUnary();
    for (size_t links = 0; AtSym("^") || AtSym("**");) {
      CountChain(links, Peek().pos);
      ParseOperation(left, &Parser::ParseUnary);
    }
    return left;
  }

  ExprAst ParseUnary() {
    if (AtSym("~")) {
      // It applies to the whole sum after it: ~1 + 1 is ~(1 + 1).
      const Position p = Advance().pos;
      DepthGuard guard(depth_, p);
      auto arg = ParseAdd();
      auto e = Node(ExprKind::Unary, p, "~");
      Finish(e, std::move(arg));
      return e;
    }
    if (AtSym("+") || AtSym("-")) {
      const Position p = Peek().pos;
      std::string op = Advance().text;
      DepthGuard guard(depth_, p);
      auto arg = ParseUnary();
      if (op == "+") return arg;
      auto e = Node(ExprKind::Unary, p, "-");
      Finish(e, std::move(arg));
      return e;
    }
    return ParsePostfix();
  }

  // CAST(value AS type), after AS or the two colons.
  QUIXOTE_OWN_FRAME ExprAst ParseTypeRef(Position p, ExprAst value) {
    DepthGuard g(depth_, p);
    auto cast = Node(ExprKind::Cast, p);
    cast.args.push_back(std::move(value));
    const auto pos = Peek().pos;
    std::string type_name = detail::FoldAscii(ParseIdent());
    std::optional<Type> nested;
    if ((type_name == "struct" || type_name == "row" || type_name == "map") && MatchSym("(")) {
      nested = ParseNestedType(type_name == "map", pos);
    } else if (type_name == "double" && MatchKw("precision")) type_name = "double precision";
    else if (type_name == "character" && MatchKw("varying")) type_name = "character varying";
    else if (type_name == "timestamp" && MatchKw("with")) {
      ExpectKw("time");
      ExpectKw("zone");
      type_name = "timestamptz";
    } else if (type_name == "timestamp" && MatchKw("without")) {
      ExpectKw("time");
      ExpectKw("zone");
      type_name = "timestamp";
    }
    if (MatchSym("(")) {
      do { cast.args.push_back(ParseExpr()); } while (MatchSym(","));
      ExpectSym(")");
      // TIMESTAMP(p) [WITH | WITHOUT TIME ZONE]: the precision comes first.
      if (type_name == "timestamp" && (AtKw("with") || AtKw("without"))) {
        const bool with = MatchKw("with");
        if (!with) ExpectKw("without");
        ExpectKw("time");
        ExpectKw("zone");
        if (with) type_name = "timestamptz";
      }
    }
    cast.text = std::move(type_name);
    // x::T[1] is not the first element of x::T, neither in DuckDB nor in PostgreSQL.
    while (AtSym("[")) {
      if (!nested) nested = ParseSqlType(cast);
      Advance();
      if (!MatchSym("]"))
        Fail(Peek().pos, "a type takes only empty brackets, as in INTEGER[]; to read an element, write (x::type)[1]");
      nested = NestedType(pos, [&] { return Type::List(*nested); });
    }
    if (nested) {
      cast.args.resize(1);
      cast.text = nested->ToString();
      cast.resolved_type = std::make_shared<const Type>(std::move(*nested));
    }
    FinalizeExpr(cast);
    return cast;
  }

  template <class Make>
  static Type NestedType(Position pos, const Make& make) {
    try {
      return make();
    } catch (const EngineError& error) {
      Fail(pos, error.what());
    }
  }

  // The type of a column, a field or the like, without a value.
  QUIXOTE_OWN_FRAME Type ParseType() {
    ExprAst none;
    none.pos = Peek().pos;
    return ParseSqlType(ParseTypeRef(Peek().pos, std::move(none)));
  }

  // STRUCT(name type, ...) or MAP(key, value), after the bracket.
  QUIXOTE_OWN_FRAME Type ParseNestedType(bool map, Position pos) {
    std::vector<Field> fields;
    std::unordered_set<std::string> seen;
    do {
      const auto place = Peek().pos;
      std::string name = map ? (fields.size() ? "value" : "key") : ParseIdent();
      if (!map && !seen.insert(detail::FoldAscii(name)).second)
        Fail(place, "two fields of the struct have the name '" + name + "'");
      fields.push_back({std::move(name), ParseType(), !map || !fields.empty(), {}});
    } while (MatchSym(","));
    ExpectSym(")");
    if (map && fields.size() != 2) Fail(pos, "MAP takes the types of its keys and values, as in MAP(VARCHAR, INTEGER)");
    return NestedType(pos, [&] { return map ? Type::Map(std::move(fields[0]), std::move(fields[1])) : Type::Struct(std::move(fields)); });
  }

  ExprAst ParsePostfix(bool time_zone = false) {
    auto expr = ParsePrimary();
    size_t links = 0;
    for (;;) {
      CountChain(links, Peek().pos);
      if (MatchSym("::")) {
        expr = ParseTypeRef(Peek().pos, std::move(expr));
      } else if (MatchSym("[")) {
        expr = ParseSubscript(std::move(expr));
      } else if (MatchSym(".")) {
        expr = ParseFieldAccess(std::move(expr));
      } else if (!time_zone && AtKw("at") && AtKw("time", 1) && AtKw("zone", 2)) {
        expr = ParseAtTimeZone(std::move(expr));
      } else {
        break;
      }
    }
    return expr;
  }

  // AT TIME ZONE binds stronger than the operators, so its zone is a value with its own postfixes. A second one takes the
  // whole result of the first.
  QUIXOTE_OWN_FRAME ExprAst ParseAtTimeZone(ExprAst timestamp) {
    const Position p = Peek().pos;
    for (int words = 0; words < 3; ++words) Advance();
    DepthGuard guard(depth_, p);
    auto call = Node(ExprKind::Call, p, "timezone");
    auto zone = ParsePostfix(true);
    call.args.push_back(std::move(zone));
    call.args.push_back(std::move(timestamp));
    FinalizeExpr(call);
    return call;
  }

  // While it lives, the count is one higher.
  struct CountScope {
    explicit CountScope(size_t& count) : count_(count) { ++count_; }
    ~CountScope() { --count_; }
    CountScope(const CountScope&) = delete;
    CountScope& operator=(const CountScope&) = delete;

   private:
    size_t& count_;
  };

  // The names that a lambda, or a list comprehension, gives an element and its place. The second one can be empty.
  struct ElementNames {
    std::string element, place;
    size_t queries;  // Subqueries around it.
  };
  static constexpr std::string_view kTransforms[] = {"list_transform", "list_apply", "array_transform", "array_apply", "apply"};
  static constexpr std::string_view kFilters[] = {"list_filter", "array_filter", "filter"};

  // x, or x, i
  ElementNames ParseElementNames() {
    ElementNames names{detail::FoldAscii(ParseIdent()), {}, queries_};
    if (MatchSym(",")) {
      const auto pos = Peek().pos;
      names.place = detail::FoldAscii(ParseIdent());
      if (names.place == names.element) Fail(pos, "an element and its place need two names");
    }
    return names;
  }

  ExprAst ParseWith(const ElementNames& names) {
    element_names_.push_back(names);
    auto body = ParseExpr();
    element_names_.pop_back();
    return body;
  }

  // The name of an element at `p`, which was read, or nothing if that is another name. The innermost lambda goes first.
  std::optional<ExprAst> ElementNamed(const std::string& folded, Position p) {
    for (size_t i = element_names_.size(); i-- > 0;) {
      const auto& names = element_names_[i];
      if (folded != names.element && folded != names.place) continue;
      if (names.queries != queries_)
        Fail(p, "'" + folded + "' is an element of a list, which a subquery inside the function cannot read. Take the list apart in the subquery, "
                "as in (SELECT max(t.v) FROM unnest(list) AS u(v) JOIN t ON t.k = u.v), or give the element another name than the column",
             ErrorCode::NotImplemented);
      auto element = Node(ExprKind::Element, p, folded);
      element.param_index = static_cast<int64_t>(2 * i + (folded == names.place ? 1 : 0));
      return element;
    }
    return std::nullopt;
  }

  // The call that computes `value` for each element of a list, or for those that meet the condition. Its number is how many
  // lambdas are around it, so that two equal ones look the same. `fn` is what the user has written.
  ExprAst MakeListApply(Position p, std::string_view fn, ExprAst list, ExprAst value, std::optional<ExprAst> condition) {
    auto call = Node(ExprKind::Call, p, "__list_apply");
    call.extra = fn;
    call.param_index = static_cast<int64_t>(element_names_.size());
    SetArgs(call, std::move(list), std::move(value));
    if (condition) call.args.push_back(std::move(*condition));
    FinalizeExpr(call);
    return call;
  }

  bool AtName(size_t offset = 0) const { return Peek(offset).kind == TokKind::Ident || Peek(offset).kind == TokKind::QuotedIdent; }

  bool AtLambdaArgument() const {
    size_t open = 0;
    for (size_t i = pos_; i + 2 < tokens_.size(); ++i) {
      const auto& t = tokens_[i];
      if (t.kind != TokKind::Symbol) continue;
      if (t.text == "(" || t.text == "[" || t.text == "{") ++open;
      else if (t.text == ")" || t.text == "]" || t.text == "}") {
        if (!open--) return false;
      } else if (t.text == "," && !open) {
        // A column can have the name `lambda`, so a name has to follow, and a colon or another name.
        const auto at = i - pos_ + 1;
        return Peek(at).kind == TokKind::Ident && Peek(at).folded == "lambda" && AtName(at + 1) && (AtSym(":", at + 2) || AtSym(",", at + 2));
      }
    }
    return false;
  }

  // The second argument of such a function: lambda x: x + 1, or lambda x, i: x + i
  QUIXOTE_OWN_FRAME ExprAst ParseLambdaCall(Position p, const std::string& fn, bool filters) {
    auto list = ParseExpr();
    const auto example = fn + "(l, lambda x: x " + (filters ? "> 1)" : "+ 1)");
    if (!MatchSym(",")) Fail(Peek().pos, fn + " needs a lambda, as in " + example);
    const auto pos = Peek().pos;
    const size_t arrow = AtName() ? 1 : AtSym("(") && AtName(1) ? (AtSym(",", 2) ? 5 : 3) : 0;
    if (arrow && AtSym("-", arrow) && AtSym(">", arrow + 1)) Fail(pos, "the arrow of a lambda is not supported; write " + example);
    if (!AtKw("lambda") || !AtName(1)) Fail(pos, fn + " needs a lambda, as in " + example);
    Advance();
    const auto names = ParseElementNames();
    if (AtSym(",")) Fail(Peek().pos, "a lambda for a list has one or two names: the element and its place");
    ExpectSym(":");
    auto body = ParseWith(names);
    ExpectSym(")");
    if (!filters) return MakeListApply(p, fn, std::move(list), std::move(body), std::nullopt);
    auto element = Node(ExprKind::Element, pos, names.element);
    element.param_index = static_cast<int64_t>(2 * element_names_.size());
    return MakeListApply(p, fn, std::move(list), std::move(element), std::move(body));
  }

  // Whether what follows a bracket is [value for x in list], where the names come after their first use. Returns the place of FOR.
  std::optional<size_t> AtComprehension() const {
    if (!has_for_) return std::nullopt;  // Each of many nested lists would look through all of them.
    size_t open = 0;
    for (size_t i = pos_; i < tokens_.size() && tokens_[i].kind != TokKind::Eof; ++i) {
      const auto& t = tokens_[i];
      if (t.kind == TokKind::Symbol) {
        if (t.text == "(" || t.text == "[" || t.text == "{") ++open;
        else if (t.text == ")" || t.text == "]" || t.text == "}") {
          if (!open--) return std::nullopt;
        } else if (t.text == "," && !open) return std::nullopt;
      } else if (!open && i > pos_ && t.kind == TokKind::Ident && t.folded == "for") {
        // `for` can also be the name of a column.
        const auto at = i - pos_, second = AtSym(",", at + 2) ? at + 3 : at + 1;
        if (AtName(at + 1) && AtName(second) && Peek(second + 1).kind == TokKind::Ident && Peek(second + 1).folded == "in") return at;
      }
    }
    return std::nullopt;
  }

  // [value for x in list if condition], after the bracket.
  QUIXOTE_OWN_FRAME ExprAst ParseComprehension(Position p, size_t at_for) {
    const auto start = pos_;
    pos_ += at_for + 1;
    const auto names = ParseElementNames();
    pos_ = start;
    auto value = ParseWith(names);
    ExpectKw("for");
    ParseElementNames();
    ExpectKw("in");
    auto list = ParseExpr();
    std::optional<ExprAst> condition;
    if (MatchKw("if")) condition = ParseWith(names);
    if (AtKw("for")) Fail(Peek().pos, "a list comprehension has one FOR; put another one inside of it, as in [[a + b for a in x] for b in y]");
    ExpectSym("]");
    return MakeListApply(p, "a list comprehension", std::move(list), std::move(value), std::move(condition));
  }

  // [a, b], after the bracket.
  QUIXOTE_OWN_FRAME ExprAst ParseListLiteral(Position p) {
    if (const auto at_for = AtComprehension()) return ParseComprehension(p, *at_for);
    auto list = Node(ExprKind::Call, p, "__list_literal");
    if (!AtSym("]")) {
      do { list.args.push_back(ParseExpr()); } while (MatchSym(","));
    }
    ExpectSym("]");
    FinalizeExpr(list);
    return list;
  }

  // MAP {'a': 1, k: 2}, after the brace. The keys are expressions, unlike the names of a struct.
  QUIXOTE_OWN_FRAME ExprAst ParseMapLiteral(Position p) {
    auto map = Node(ExprKind::Call, p, "map");
    map.args.resize(2);
    for (auto& list : map.args) {
      list.kind = ExprKind::Call;
      list.pos = p;
      list.text = "__list_literal";
    }
    if (!AtSym("}")) {
      do {
        map.args[0].args.push_back(ParseExpr());
        ExpectSym(":");
        map.args[1].args.push_back(ParseExpr());
      } while (MatchSym(","));
    }
    ExpectSym("}");
    for (auto& list : map.args) FinalizeExpr(list);
    FinalizeExpr(map);
    return map;
  }

  // {'a': 1, b: 2}, after the brace.
  QUIXOTE_OWN_FRAME ExprAst ParseStructLiteral(Position p) {
    auto fields = Node(ExprKind::Call, p, "struct_pack");
    if (AtSym("}")) Fail(Peek().pos, "a struct needs at least one field, as in {'a': 1}");
    do {
      if (Peek().kind != TokKind::String && Peek().kind != TokKind::Ident && Peek().kind != TokKind::QuotedIdent)
        Fail(Peek().pos, "expected the name of a field, as in {'a': 1}, got " + Describe(Peek()));
      fields.arg_names.push_back(Advance().text);
      ExpectSym(":");
      fields.args.push_back(ParseExpr());
    } while (MatchSym(","));
    ExpectSym("}");
    FinalizeExpr(fields);
    return fields;
  }

  // value.name, after the dot.
  QUIXOTE_OWN_FRAME ExprAst ParseFieldAccess(ExprAst&& value) {
    const Position p = Peek().pos;
    if (AtSym("*")) Fail(p, "a value has no '.*'; name the fields, as in (value).a, (value).b");
    std::string name = ParseIdent();
    if (AtSym("(")) Fail(p, "a function is not called with a dot; write " + name + "(value)");
    return FieldAst(std::move(value), std::move(name), p);
  }

  QUIXOTE_OWN_FRAME ExprAst FieldAst(ExprAst value, std::string name, Position p) {
    auto field = Node(ExprKind::String, p, std::move(name));
    auto access = Node(ExprKind::Call, value.pos, "struct_field");
    Finish(access, std::move(value), std::move(field));
    return access;
  }

  // value[a], or value[a:b] where either end can be left out, after the bracket.
  QUIXOTE_OWN_FRAME ExprAst ParseSubscript(ExprAst&& value) {
    const Position p = Peek().pos;
    std::optional<ExprAst> first;
    if (!AtSym(":")) first = ParseExpr();
    ExprAst sub;
    sub.pos = p;
    if (MatchSym(":")) {
      sub.kind = ExprKind::Call;
      sub.text = "array_slice";
      auto last = AtSym("]") ? IntegerAst("-1", p) : ParseExpr();
      SetArgs(sub, std::move(value), first ? std::move(*first) : IntegerAst("1", p), std::move(last));
    } else {
      sub.kind = ExprKind::Subscript;
      SetArgs(sub, std::move(value), std::move(*first));
    }
    ExpectSym("]");
    FinalizeExpr(sub);
    return sub;
  }

  bool AtUnitTypeName() const {
    return AtKw("timestamp_s") || AtKw("timestamp_ms") || AtKw("timestamp_us") || AtKw("timestamp_ns") || AtKw("time_ns");
  }

  // TIMESTAMP_S '...' is CAST('...' AS TIMESTAMP_S), and so for the other units.
  QUIXOTE_OWN_FRAME ExprAst ParseUnitLiteral() {
    auto cast = Node(ExprKind::Cast, Peek().pos);
    cast.text = Advance().folded;
    auto text = Node(ExprKind::String, cast.pos);
    text.text = Advance().text;
    cast.args.push_back(std::move(text));
    FinalizeExpr(cast);
    return cast;
  }

  static ExprAst IntegerAst(std::string_view text, Position p) {
    auto number = Node(ExprKind::Number, p, std::string(text));
    return number;
  }

  // One part, or an Interval with several in args.
  ExprAst IntervalFromText(const std::string& text, Position p) {
    auto parts = ParseIntervalText(text, p);
    if (parts.size() == 1) return std::move(parts.front());
    auto e = Node(ExprKind::Interval, p);
    e.args = std::move(parts);
    FinalizeExpr(e);
    return e;
  }

  // number * INTERVAL 1 unit
  ExprAst TimesInterval(ExprAst number, std::string unit, Position p) {
    auto one = Node(ExprKind::Interval, p, std::move(unit));
    one.extra = "1";
    auto product = Node(ExprKind::Binary, p, "*");
    Finish(product, std::move(number), std::move(one));
    return product;
  }

  ExprAst ParseInterval(Position p) {
    // Supports INTERVAL '90' DAY, INTERVAL '90 days', INTERVAL 90 DAY, INTERVAL (n) DAY, and as an Interval
    // with parts in args, INTERVAL '1 year 2 months'.
    if (MatchSym("(")) {  // INTERVAL (n) DAY
      auto number = ParseExpr();
      ExpectSym(")");
      const auto unit = Peek().kind == TokKind::Ident ? TryNormalizeIntervalUnit(Peek().folded) : std::nullopt;
      if (!unit) Fail(Peek().pos, "expected INTERVAL unit (DAY, MONTH, YEAR, ...)");
      Advance();
      return TimesInterval(std::move(number), *unit, p);
    }
    std::string val_text, unit_text;
    if (Peek().kind == TokKind::String) {
      std::string raw = Advance().text;
      const auto first = raw.find_first_not_of(" \t");
      if (first == std::string::npos) raw.clear();
      else raw = raw.substr(first, raw.find_last_not_of(" \t") - first + 1);
      // Check if unit is embedded inside string e.g. '90 days' or '-3 months'
      auto sp = raw.find_first_of(" \t");
      if (sp != std::string::npos) {
        val_text = raw.substr(0, sp);
        auto rest = raw.substr(sp);
        auto ns = rest.find_first_not_of(" \t");
        if (ns != std::string::npos) unit_text = rest.substr(ns);
      } else {
        val_text = std::move(raw);
      }
      const bool whole = val_text.find_first_not_of("0123456789", val_text.starts_with('-') || val_text.starts_with('+')) ==
                             std::string::npos && val_text.find_first_of("0123456789") != std::string::npos;
      // '2' DAY has its unit after the text. '1h30m' has its own, so what follows is not one.
      const bool unit_follows = unit_text.empty() && whole && Peek().kind == TokKind::Ident &&
                                !IsAliasStopKeyword(Peek().folded) && !AtKw("is") && !AtKw("in") &&
                                !AtKw("between") && !AtKw("not");
      if (unit_text.empty() ? !unit_follows : !whole || !TryNormalizeIntervalUnit(unit_text)) {
        return IntervalFromText(val_text + " " + unit_text, p);
      }
    } else if (Peek().kind == TokKind::Number) {
      val_text = Advance().text;
    } else if (AtSym("-") && Peek(1).kind == TokKind::Number) {
      Advance();
      val_text = "-" + Advance().text;
    } else {
      Fail(Peek().pos, "expected string or integer after INTERVAL");
    }
    if (unit_text.empty()) {
      if (Peek().kind != TokKind::Ident) Fail(Peek().pos, "expected INTERVAL unit (DAY, MONTH, YEAR, ...)");
      unit_text = Advance().folded;
      // Optional ISO INTERVAL '90' DAY (3) precision specifier
      if (MatchSym("(")) { (void)ParseExpr(); ExpectSym(")"); }
    } else {
      unit_text = detail::FoldAscii(unit_text);
    }
    if (!TryNormalizeIntervalUnit(unit_text)) return IntervalFromText(val_text + " " + unit_text, p);
    // Validate integer count
    (void)ParseSqlInt64(val_text, p);
    auto e = Node(ExprKind::Interval, p, std::move(unit_text));
    e.extra = std::move(val_text);
    return e;
  }

  // A healthy parse does one primary per operand, so O(tokens) in all. A grammar
  // path that re-parses the same text (a grouping tuple whose parenthesized
  // expression continues) can be exponential; this stops it long before it
  // exhausts time, without affecting any statement a person would write.
  size_t parse_work_ = 0;
  void CountParseWork(const Position& p) {
    if (++parse_work_ > 64 * tokens_.size() + 4096) Fail(p, "SQL statement is too complex to parse");
  }

  ExprAst ParsePrimary() {
    DepthGuard guard(depth_, Peek().pos);
    const auto& t = Peek();
    const Position p = t.pos;
    CountParseWork(p);

    if (t.kind == TokKind::Number) {
      auto e = Node(ExprKind::Number, p, t.text);
      e.flag2 = !t.folded.empty();  // decimal point without exponent
      e.flag = t.is_float || e.flag2;  // any non-integer literal
      Advance();
      return e;
    }
    if (t.kind == TokKind::String) {
      auto e = Node(ExprKind::String, p, t.text);
      Advance();
      return e;
    }
    if (t.kind == TokKind::Param) {
      auto e = Node(ExprKind::Param, p, t.text);
      e.param_index = TakeParam();
      return e;
    }
    if (MatchSym("(")) {
      if (AtQueryStart() || (AtSym("(") && LookaheadIsParenthesizedQuery())) {
        auto sub = std::make_shared<QueryAst>(ParseQuery());
        ExpectSym(")");
        auto e = Node(ExprKind::ScalarSubquery, p);
        e.subquery = std::move(sub);
        SetNesting(e);
        return e;
      }
      auto inner = ParseExpr();
      if (MatchSym(",")) {
        auto tup = Node(ExprKind::Tuple, p);
        tup.args.push_back(std::move(inner));
        do {
          tup.args.push_back(ParseExpr());
        } while (MatchSym(","));
        ExpectSym(")");
        FinalizeExpr(tup);
        return tup;
      }
      ExpectSym(")");
      return inner;
    }
    if (MatchKw("null")) {
      auto e = Node(ExprKind::Null, p);
      return e;
    }
    if (MatchKw("true") || MatchKw("false")) {
      auto e = Node(ExprKind::Boolean, p);
      e.flag = tokens_[pos_ - 1].folded == "true";
      return e;
    }
    if (MatchKw("exists")) {
      ExpectSym("(");
      auto sub = std::make_shared<QueryAst>(ParseQuery());
      ExpectSym(")");
      auto e = Node(ExprKind::Exists, p);
      e.flag = false;
      e.subquery = std::move(sub);
      SetNesting(e);
      return e;
    }
    if (MatchKw("case")) {
      auto e = Node(ExprKind::Case, p);
      if (!AtKw("when")) {
        e.flag = true;  // simple CASE <operand> WHEN ...
        e.args.push_back(ParseExpr());
      }
      if (!AtKw("when")) Fail(Peek().pos, "CASE requires at least one WHEN branch");
      size_t arms = 0;
      while (MatchKw("when")) {
        CountChain(arms, Peek().pos);
        e.args.push_back(ParseExpr());
        ExpectKw("then");
        e.args.push_back(ParseExpr());
      }
      if (MatchKw("else")) {
        e.args.push_back(ParseExpr());
      } else {
        auto n = Node(ExprKind::Null, Peek().pos);
        e.args.push_back(std::move(n));
      }
      ExpectKw("end");
      // Searched CASE lowers into one nested IfElse per WHEN branch.
      FinalizeExpr(e, !e.flag ? static_cast<uint32_t>(arms) : 0);
      return e;
    }
    if (const bool is_try = AtKw("try_cast") && Peek(1).kind == TokKind::Symbol && Peek(1).text == "(";
        MatchKw("cast") || is_try) {
      if (is_try) Advance();
      ExpectSym("(");
      auto arg = ParseExpr();
      ExpectKw("as");
      auto cast = ParseTypeRef(p, std::move(arg));
      cast.flag = is_try;
      ExpectSym(")");
      return cast;
    }
    if (MatchKw("extract")) {
      ExpectSym("(");
      const auto field = detail::FoldAscii(Peek().kind == TokKind::String ? Advance().text : ParseIdent());
      ExpectKw("from");
      auto arg = ParseExpr();
      ExpectSym(")");
      std::string canonical = field;
      if (canonical == "years" || canonical == "quarters" || canonical == "months" ||
          canonical == "weeks" || canonical == "days" || canonical == "hours" ||
          canonical == "minutes" || canonical == "seconds") {
        canonical.pop_back();
      }
      if (canonical == "dow" || canonical == "weekday") canonical = "dayofweek";
      else if (canonical == "doy") canonical = "dayofyear";
      else if (canonical == "weekofyear") canonical = "week";
      auto call = Node(ExprKind::Call, p);
      if (canonical == "year" || canonical == "quarter" || canonical == "month" ||
          canonical == "week" || canonical == "day" || canonical == "hour" ||
          canonical == "minute" || canonical == "second" || canonical == "dayofweek" ||
          canonical == "isodow" || canonical == "isoyear" || canonical == "yearweek" || canonical == "dayofyear" || canonical == "epoch") {
        call.text = std::move(canonical);
        SetArgs(call, std::move(arg));
      } else {
        auto unit = Node(ExprKind::String, p, field);
        call.text = "date_part";
        SetArgs(call, std::move(unit), std::move(arg));
      }
      FinalizeExpr(call);
      return call;
    }
    if (MatchKw("interval")) return ParseInterval(p);
    // Typed literals: DATE '...', TIMESTAMP '...', DECIMAL '...'
    if (AtKw("date") && Peek(1).kind == TokKind::String) {
      Advance();
      auto e = Node(ExprKind::Date, p);
      e.text = Advance().text;
      return e;
    }
    // X'0A1B' (no space before the quote) is a byte string: from_hex('0A1B').
    if (AtKw("x") && Peek(1).kind == TokKind::String && Peek(0).end == Peek(1).begin) {
      Advance();
      auto text = Node(ExprKind::String, p);
      text.text = Advance().text;
      auto call = Node(ExprKind::Call, p, "from_hex");
      call.args.push_back(std::move(text));
      FinalizeExpr(call);
      return call;
    }
    // TIME '...' is CAST('...' AS TIME).
    if (AtKw("time") && Peek(1).kind == TokKind::String) {
      Advance();
      auto text = Node(ExprKind::String, p);
      text.text = Advance().text;
      auto cast = Node(ExprKind::Cast, p, "time");
      // More than six fraction digits keep nanoseconds: TIME(9).
      const auto dot = text.text.find('.');
      const bool nanos = dot != std::string::npos && text.text.size() - dot - 1 > 6;
      cast.args.push_back(std::move(text));
      if (nanos) {
        auto digits = Node(ExprKind::Number, p, "9");
        cast.args.push_back(std::move(digits));
      }
      FinalizeExpr(cast);
      return cast;
    }
    if (AtUnitTypeName() && Peek(1).kind == TokKind::String) return ParseUnitLiteral();
    // TIMESTAMP WITH TIME ZONE '...' and TIMESTAMP WITHOUT TIME ZONE '...'.
    if (AtKw("timestamp") && (AtKw("with", 1) || AtKw("without", 1)) && AtKw("time", 2) && AtKw("zone", 3) &&
        Peek(4).kind == TokKind::String) {
      Advance();
      const bool utc = Advance().folded == "with";
      Advance();
      Advance();
      auto e = Node(ExprKind::Timestamp, p);
      e.text = Advance().text;
      e.flag = utc;
      e.flag2 = !utc;  // explicitly naive: a written UTC offset is ignored, as in PostgreSQL
      return e;
    }
    if ((AtKw("timestamp") || AtKw("timestamptz")) && Peek(1).kind == TokKind::String) {
      const bool utc = Advance().folded == "timestamptz";
      auto e = Node(ExprKind::Timestamp, p);
      e.text = Advance().text;
      e.flag = utc;
      return e;
    }
    if ((AtKw("decimal") || AtKw("numeric")) && Peek(1).kind == TokKind::String) {
      Advance();
      auto e = Node(ExprKind::Decimal, p);
      e.text = Advance().text;
      return e;
    }
    // A list: [a, b] or ARRAY[a, b].
    if (t.kind == TokKind::Ident && t.folded == "array" && Peek(1).kind == TokKind::Symbol && Peek(1).text == "[") Advance();
    if (MatchSym("[")) return ParseListLiteral(p);
    if (MatchSym("{")) return ParseStructLiteral(p);
    if (t.kind == TokKind::Ident && t.folded == "map" && Peek(1).kind == TokKind::Symbol && Peek(1).text == "{") {
      Advance();
      Advance();
      return ParseMapLiteral(p);
    }

    if (t.kind == TokKind::Ident || t.kind == TokKind::QuotedIdent) {
      const bool quoted = t.kind == TokKind::QuotedIdent;
      const std::string name = Advance().text;
      const std::string folded = detail::FoldAscii(name);
      // Function call
      if (!quoted && MatchSym("(")) {
        const bool filters = std::ranges::find(kFilters, folded) != std::end(kFilters);
        // A host can have a function of its own that is called apply() or filter().
        if ((filters || std::ranges::find(kTransforms, folded) != std::end(kTransforms)) && (folded.find('_') != folded.npos || AtLambdaArgument()))
          return ParseLambdaCall(p, folded, filters);
        return ParseFunctionCall(p, folded);
      }
      if (auto element = ElementNamed(folded, p)) {
        size_t dot_links = 0;
        while (MatchSym(".")) {
          CountChain(dot_links, Peek().pos);
          *element = ParseFieldAccess(std::move(*element));
        }
        return std::move(*element);
      }
      // Qualified column or table.* or struct field access (a.b or a.b.c)
      if (MatchSym(".")) {
        if (MatchSym("*")) {
          auto star = Node(ExprKind::Star, p);
          star.qualifier = name;
          return star;
        }
        std::string second = ParseIdent();
        auto col = Node(ExprKind::Column, p);
        col.qualifier = name;
        col.text = std::move(second);
        // Handle deeper dot chains (e.g. t.struct_col.field) as struct_field calls
        size_t dot_links = 0;
        while (MatchSym(".")) {
          const Position at = Peek().pos;
          CountChain(dot_links, at);
          const auto last = source_.substr(Peek().begin, Peek().end - Peek().begin);
          std::string field = ParseIdent();
          col = FieldAst(std::move(col), std::move(field), at);
          col.args[1].spelling = last;  // t.s.f is named after f, unlike (t.s).f
        }
        return col;
      }
      auto col = Node(ExprKind::Column, p, name);
      col.flag = quoted;
      return col;
    }
    Fail(p, "unexpected token in expression: " + Describe(t));
  }

  ExprAst ParseFunctionCall(Position p, std::string fn) {
    auto call = Node(ExprKind::Call, p, std::move(fn));
    call.host_aggregate = host_aggregates_ && host_aggregates_(detail::FoldAscii(call.text));
    std::optional<Position> nulls_pos;  // of IGNORE NULLS or RESPECT NULLS
    if (call.text == "substring" || call.text == "substr") {
      auto s = ParseExpr();
      call.args.push_back(std::move(s));
      if (MatchKw("from")) {
        call.args.push_back(ParseExpr());
        if (MatchKw("for")) call.args.push_back(ParseExpr());
      } else {
        while (MatchSym(",")) call.args.push_back(ParseExpr());
      }
      ExpectSym(")");
    } else if (call.text == "position") {
      auto needle = ParseConcat();
      ExpectKw("in");
      auto haystack = ParseExpr();
      ExpectSym(")");
      call.text = "strpos";
      call.args.push_back(std::move(haystack));
      call.args.push_back(std::move(needle));
    } else if (call.text == "trim") {
      if (MatchKw("leading")) call.text = "ltrim";
      else if (MatchKw("trailing")) call.text = "rtrim";
      else MatchKw("both");
      // trim([characters] FROM string) or trim(string [, characters])
      std::optional<ExprAst> characters;
      if (!AtKw("from")) characters = ParseExpr();
      if (MatchKw("from")) {
        call.args.push_back(ParseExpr());
        if (characters) call.args.push_back(std::move(*characters));
      } else {
        call.args.push_back(std::move(*characters));
      }
      while (MatchSym(",")) call.args.push_back(ParseExpr());
      ExpectSym(")");
    } else if (AtSym("*") && call.text == "count") {
      auto star = Node(ExprKind::Star, Advance().pos);
      call.args.push_back(std::move(star));
      ExpectSym(")");
    } else {
      if (MatchKw("distinct")) call.flag = true;
      else MatchKw("all");
      if (!AtSym(")")) {
        do {
          const auto pos = Peek().pos;
          if (auto name = ParseArgumentName(); !name.empty()) {
            if (call.text != "struct_pack") Fail(pos, "only a table function takes arguments by name");
            call.arg_names.resize(call.args.size());
            call.arg_names.push_back(std::move(name));
          }
          call.args.push_back(ParseExpr());
        } while (MatchSym(","));
        if (MatchKw("order")) {
          ExpectKw("by");
          ParseAggregateOrder(call);
        }
        if ((AtKw("ignore") || AtKw("respect")) && AtKw("nulls", 1)) {
          nulls_pos = Peek().pos;
          call.flag2 = Advance().folded == "ignore";
          Advance();
        }
      }
      ExpectSym(")");
    }
    if (AtKw("within") && AtKw("group", 1)) {
      if (!call.order_flags.empty()) Fail(Peek().pos, "an aggregate takes one ORDER BY clause");
      if (!call.text.starts_with("percentile_") && call.text != "listagg" && call.text != "string_agg")
        Fail(Peek().pos, "WITHIN GROUP is not supported for " + call.text, ErrorCode::NotImplemented);
      Advance();
      Advance();
      ExpectSym("(");
      ExpectKw("order");
      ExpectKw("by");
      ParseAggregateOrder(call);
      ExpectSym(")");
    }
    if (MatchKw("filter")) {
      ExpectSym("(");
      ExpectKw("where");
      call.filter = std::make_shared<ExprAst>(ParseExpr());
      ExpectSym(")");
    }
    if (MatchKw("over")) {
      auto win = std::make_shared<WindowAst>();
      if (AtSym("(")) {
        *win = ParseWindowSpec();
      } else {
        const auto& t = Peek();
        if (t.kind == TokKind::Ident && IsAliasStopKeyword(t.folded)) {
          Fail(t.pos, "expected window name or '(' after OVER, got " + Describe(t));
        }
        win->pos = t.pos;
        win->ref_name = ParseIdent();
      }
      call.window = std::move(win);
    }
    if (!call.order_flags.empty()) {
      if (call.window) Fail(p, "ORDER BY among the arguments of a window function is not supported", ErrorCode::NotImplemented);
      if (!call.host_aggregate && !IsAggregateName(call.text)) Fail(p, "ORDER BY among the arguments of " + call.text + ", which is not an aggregate");
    }
    if (nulls_pos && !call.window) Fail(*nulls_pos, "IGNORE NULLS and RESPECT NULLS require an OVER clause");
    if (call.text == "date_add" && call.args.size() == 2 && !call.flag && !call.filter && !call.window)
      return AddTerm(std::move(call.args[0]), "+", std::move(call.args[1]), p);
    if (call.text.starts_with("to_") && call.args.size() == 1 && !call.flag && !call.filter && !call.window)
      if (const auto unit = TryNormalizeIntervalUnit(call.text.substr(3)); unit && call.text.ends_with('s'))
        return TimesInterval(std::move(call.args[0]), *unit, p);
    FinalizeExpr(call);
    return call;
  }

  // The ORDER BY expressions of an aggregate follow its arguments.
  void ParseAggregateOrder(ExprAst& call) {
    do {
      call.args.push_back(ParseExpr());
      int flags = MatchKw("desc") ? 1 : 0;
      if (!flags) MatchKw("asc");
      if (MatchKw("nulls")) {
        if (MatchKw("first")) flags += 2;
        else if (!MatchKw("last")) Fail(Peek().pos, "expected FIRST or LAST after NULLS");
      }
      call.order_flags.push_back(static_cast<char>('0' + flags));
    } while (MatchSym(","));
  }

  WindowAst ParseWindowSpec() {
    WindowAst win;
    win.pos = Peek().pos;
    ExpectSym("(");
    if (!AtSym(")") && !(AtKw("partition") && AtKw("by", 1)) && !(AtKw("order") && AtKw("by", 1)) &&
        !AtKw("rows") && !AtKw("range") && !AtKw("groups") &&
        (Peek().kind == TokKind::Ident || Peek().kind == TokKind::QuotedIdent)) {
      win.ref_name = ParseIdent();
      win.extends_ref = true;
    }
    if (MatchKw("partition")) {
      ExpectKw("by");
      do { win.partition_by.push_back(ParseExpr()); } while (MatchSym(","));
    }
    if (MatchKw("order")) {
      ExpectKw("by");
      do {
        OrderAst ord;
        ord.expr = ParseExpr();
        if (MatchKw("desc")) ord.descending = true;
        else MatchKw("asc");
        if (MatchKw("nulls")) {
          if (MatchKw("first")) ord.nulls_first = true;
          else if (MatchKw("last")) ord.nulls_first = false;
          else Fail(Peek().pos, "expected FIRST or LAST after NULLS");
        }
        win.order_by.push_back(std::move(ord));
      } while (MatchSym(","));
    }
    if (AtKw("rows") || AtKw("range") || AtKw("groups")) win.frame = ParseFrame();
    ExpectSym(")");
    return win;
  }

  FrameAst ParseFrame() {
    FrameAst frame;
    const auto unit = Advance().folded;
    frame.unit = unit == "rows" ? WindowFrame::Unit::Rows
               : unit == "groups" ? WindowFrame::Unit::Groups : WindowFrame::Unit::Range;
    if (MatchKw("between")) {
      frame.start = ParseFrameBound();
      ExpectKw("and");
      frame.end = ParseFrameBound();
    } else {
      frame.start = ParseFrameBound();
      frame.end.pos = frame.start.pos;
    }
    using Bound = FrameBoundAst;
    const auto start = frame.start.kind, end = frame.end.kind;
    if (start == Bound::UnboundedFollowing) Fail(frame.start.pos, "frame start cannot be UNBOUNDED FOLLOWING");
    if (end == Bound::UnboundedPreceding) Fail(frame.end.pos, "frame end cannot be UNBOUNDED PRECEDING");
    if (start == Bound::CurrentRow && end == Bound::Preceding)
      Fail(frame.end.pos, "frame starting from current row cannot have preceding rows");
    if (start == Bound::Following && (end == Bound::Preceding || end == Bound::CurrentRow))
      Fail(frame.end.pos, "frame starting from following row cannot end before it");
    if (MatchKw("exclude")) {
      if (MatchKw("current")) {
        ExpectKw("row");
        frame.exclude = WindowFrame::Exclude::CurrentRow;
      } else if (MatchKw("group")) {
        frame.exclude = WindowFrame::Exclude::Group;
      } else if (MatchKw("ties")) {
        frame.exclude = WindowFrame::Exclude::Ties;
      } else {
        ExpectKw("no");
        ExpectKw("others");
      }
    }
    return frame;
  }

  FrameBoundAst ParseFrameBound() {
    FrameBoundAst bound;
    bound.pos = Peek().pos;
    if (AtKw("unbounded") && (AtKw("preceding", 1) || AtKw("following", 1))) {
      Advance();
      bound.kind = Advance().folded == "preceding" ? FrameBoundAst::UnboundedPreceding
                                                   : FrameBoundAst::UnboundedFollowing;
    } else if (AtKw("current") && AtKw("row", 1)) {
      Advance();
      Advance();
    } else {
      bound.offset = ParseExpr();
      bound.kind = MatchKw("preceding") ? FrameBoundAst::Preceding : FrameBoundAst::Following;
      if (bound.kind == FrameBoundAst::Following) ExpectKw("following");
    }
    return bound;
  }

  std::shared_ptr<const SqlText> text_;
  std::string_view source_;
  std::vector<Token> tokens_;
  HostAggregateNames host_aggregates_;
  size_t pos_ = 0;
  size_t depth_ = 0;
  size_t param_count_ = 0;
  size_t queries_ = 0;  // The one at hand and those around it.
  std::vector<ElementNames> element_names_;  // The innermost last.
  const bool has_for_ = std::ranges::any_of(tokens_, [](const Token& t) { return t.kind == TokKind::Ident && t.folded == "for"; });
  bool seen_qmark_ = false;
  bool seen_numbered_ = false;
  std::vector<LimitParam> limit_params_;
  const LimitValues* limits_;
};

}  // namespace

namespace {

template <class Node>
void SetFromParts(Node& node) {
  uint32_t deepest = 0;
  ForEachPartOf(node, [&](const auto& part) { deepest = std::max(deepest, part.nesting); });
  node.nesting = deepest + 1;
  if (node.nesting > detail::DepthLimit(kMaxNesting)) Fail(node.pos, "SQL nesting depth exceeds limit");
}

}  // namespace

void SetNesting(ExprAst& expr) { SetFromParts(expr); }
void SetNesting(TableRefAst& table) { SetFromParts(table); }
void SetNesting(QueryAst& query) { SetFromParts(query); }

void ExprList::ReleaseDeep() noexcept {
  constexpr uint32_t kRecurse = 32;  // what may be left to the destructors of the elements
  for (auto& element : *this) {
    if (element.nesting <= kRecurse || element.args.empty()) continue;
    try {
      detail::ReleaseTree(std::make_shared<ExprList>(std::move(element.args)));
    } catch (const std::bad_alloc&) {
      // As in ReleaseTree: the element destroys its arguments, and where the stack ends, they leak.
      if (detail::StackLeft() < detail::kStackReserve) detail::Abandon(std::move(element.args));
    }
  }
}

ExprAst CombineTerms(std::string_view op, std::vector<ExprAst> terms) {
  auto combine = [&](auto& self, size_t begin, size_t end) -> ExprAst {
    if (end - begin == 1) return std::move(terms[begin]);
    const size_t middle = terms.size() <= kMaxNestedTerms ? end - 1 : begin + (end - begin) / 2;
    auto e = Node(ExprKind::Binary, terms[middle].pos, std::string(op));
    e.args.reserve(2);
    e.args.push_back(self(self, begin, middle));
    e.args.push_back(self(self, middle, end));
    e.ast_depth = std::max(e.args[0].ast_depth, e.args[1].ast_depth) + 1;
    if (e.ast_depth > kMaxAstDepth) Fail(e.pos, "SQL expression exceeds the depth limit");
    SetNesting(e);
    return e;
  };
  return combine(combine, 0, terms.size());
}

StatementAst ParseStatement(std::shared_ptr<const SqlText> text, HostAggregateNames host_aggregates) {
  auto tokens = Tokenize(*text);
  return Parser(std::move(text), std::move(tokens), std::move(host_aggregates)).ParseSingle();
}

StatementAst ParseStatement(std::string_view sql, HostAggregateNames host_aggregates) {
  return ParseStatement(std::make_shared<const SqlText>(std::string(sql)), std::move(host_aggregates));
}

StatementAst ParseAgain(const StatementAst& statement, HostAggregateNames host_aggregates, const LimitValues& limits) {
  const auto begin = statement.source_pos.offset;
  return Parser(statement.text, Tokenize(*statement.text, begin, begin + statement.source_text.size()), std::move(host_aggregates),
                &limits).ParseSingle();
}

std::vector<StatementAst> ParseScript(std::string_view script, HostAggregateNames host_aggregates) {
  auto text = std::make_shared<const SqlText>(std::string(script));
  auto tokens = Tokenize(*text);
  return Parser(std::move(text), std::move(tokens), std::move(host_aggregates)).ParseAll();
}

}  // namespace quixote::sql
