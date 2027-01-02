// SPDX-License-Identifier: MIT
// The text of a Sancho program as a tree.
#pragma once
#include <algorithm>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "quixote/error.h"
#include "quixote/runtime.h"
#include "stack_guard.h"

namespace quixote::sancho {
// Counted from 1, the column in characters. `length` of them, on one line, are what a message is about. The lines are those of all files of a program
// together, see Files, so what stands above something has a smaller number, whichever file it is in.
struct Place {
  std::size_t line = 1, column = 1, length = 0;
  // Functions, definitions and measures are written out where they are used. This says at which use, as its number among the Uses, or 0.
  std::uint32_t use = 0;
};

// A use of a function, or of a definition or a measure of a table. Number 0 is none. A place in the body may have its own use already,
// by a function that is written out there. That is `inside`, so each function around it adds one use, however many there are inside.
struct Use {
  std::shared_ptr<const std::string> function;
  Place place;
  std::uint32_t inside = 0;
};
using Uses = std::vector<Use>;

// A program with the files that it uses, `use bars from "library/bars.sancho"`. They are one text here, in which each file stands above those that use it,
// and the program itself last.
struct Files {
  struct File {
    std::string path;  // As the program names it. The program itself has none.
    std::size_t first_line = 1, begin = 0, size = 0;  // Where it stands in the whole text.
  };
  std::vector<File> files;
  std::string whole;
  std::string_view Text(const File& file) const { return std::string_view(whole).substr(file.begin, file.size); }
  // The file that has this line of the whole text.
  std::size_t Of(std::size_t line) const;
};
// Finds the files that a program uses, and those that they use. `given` has their texts under their names. `check` is called before each text is read, and
// throws if nobody waits for this any more.
Files Gather(std::string_view program, const std::map<std::string, std::string>& given, const std::function<void()>& check = {});
// The names of the files that this text itself uses, for a caller that has to read them first. It says nothing of a mistake in the text, and can then
// leave out some: who runs the program hears of it.
std::vector<std::string> UsedFiles(std::string_view text);

// What a file declares has a name of its own among all files. Nobody sees what is added to it: messages leave it out, by Shown(). Two names that are
// shown the same can be of two files, so what a name means is always asked of the text that has it, see Seen.
std::string NameIn(std::size_t file, const std::string& name);
std::string Shown(std::string text);

// While this lives, messages of this thread about a place find its uses and its file here.
class UsesScope {
 public:
  UsesScope(const Uses& uses, const Files& files);
  ~UsesScope();
  UsesScope(const UsesScope&) = delete;
  UsesScope& operator=(const UsesScope&) = delete;

 private:
  const Uses* const previous_;
  const Files* const files_;
};
// A line as its file counts it, and the name of the file if it is not the program itself.
struct InFile {
  std::size_t line;
  std::optional<std::string> file = {};
};
InFile FileOf(std::size_t line);
// For a message, such as "line 7 of library/bars.sancho" for a place in another file than `from`.
std::string LineOf(Place place, Place from);
// Where the function is used that `use` belongs to, and so on, from the inside to a table.
std::vector<SanchoMistake::Use> UsesOf(const Uses& uses, std::uint32_t use);
// For a message, such as "\n    in `vwap`, used in line 6, column 11". Nothing for no uses. `file` has the words that they are about.
std::string InFunctions(const std::vector<SanchoMistake::Use>& uses, const std::optional<std::string>& file);

// What Refuse() throws.
class Mistake final : public EngineError {
 public:
  explicit Mistake(SanchoMistake what);
  const SanchoMistake& parts() const { return *parts_; }

 private:
  std::shared_ptr<const SanchoMistake> parts_;  // Shared, as the text of every error is.
};

// What is wrong, where, and what to write instead.
std::string Message(Place place, const std::string& message, const std::string& hint = {});
[[noreturn]] void Refuse(Place place, const std::string& message, const std::string& hint = {},
                         ErrorCode code = ErrorCode::Invalid);
// For what the language has and this implementation does not.
[[noreturn]] void NotYet(Place place, const std::string& what, const std::string& hint = {});

// What the names in a text stand for: the tables and the values above it. A name of another file, or in one, has another one inside, see NameIn().
using Seen = std::map<std::string, std::string, std::less<>>;

// The places of the names of a list.
using Places = std::map<std::string, std::size_t, std::less<>>;

struct Node;
// Each node has one owner. It is no unique_ptr, because that would free a deep tree by one call for each level. An error at the end of the stack
// frees the program there on Windows.
using NodePtr = detail::TreePtr<Node>;

// One way to read an `otherwise` that lacks brackets. It makes sense if one of `parts` can be missing.
struct Reading {
  std::vector<const Node*> parts;
  std::string text;
};

// The rows of the table itself that an aggregate goes along.
struct Along {
  enum class Way : uint8_t { Last, LastUpTo, Next, History, Within };
  Way way;
  Place place;
  NodePtr size;  // Of Last and Next: a number of rows, or a length of time.
  bool rows;     // Whether `size` counts rows.
  std::vector<NodePtr> peers;  // Of Within: what the rows have in common. Nothing for `all`.
};

// A name by itself in a function or a condition about rows of another table that have it as well, for a message about it. `is` says what it is
// there, and `instead` how else to write it.
struct Bare {
  std::string name;
  Place place;
  std::string is, instead;
};

// The part of a program that is one value, or one row.
struct Node {
  enum class Kind : uint8_t {
    Int, Decimal, Float, Text, Bool,  // `text` is the value, for a Text without its quotes.
    Duration,    // `text` is the number of nanoseconds.
    Period,      // `text` is a number of months and one of days, such as "3 0". One of them is 0.
    Date,        // `text` is the number of days since 1970.
    Instant,     // `text` is the number of nanoseconds since 1970.
    TimeOfDay,   // `text` is the number of nanoseconds since midnight.
    Name,        // `text`. What it means depends on where it stands, and only Sight::Of() and what comes before it there decide that.
    Table,       // `text` is a table, in front of a dot, and nothing else that has this name. A parameter stands for it.
    Source,      // The same for the table that the text is about, so this is its current row: `T` in `each row of T`, or in a definition the table that has it.
    Constant,    // `text` is a value for the whole program, also where a column has the same name.
    Parameter,   // `text`, only in the body of a function
    Field,       // `text` is a column of the rows that a definition is about: those of the table that has it, or that the table here goes along.
    Column,      // `text` of parts[0], which is a row or the name of a table.
    Minus,       // of parts[0]
    Arithmetic,  // `text` is the operator between parts[0] and parts[1].
    Missing,
    Compare,     // `text` is the operator between parts[0] and parts[1].
    Same,        // parts[0] `same as` parts[1]
    Like,        // parts[0] `like` parts[1]
    In,          // parts[0] `in` the others
    Between,     // parts[0] and its bounds. `lower` and `upper` are their words, and an empty one has no part.
    IsMissing, IsPresent, Not,  // of parts[0]
    And, Or,     // of parts[0] and parts[1]
    If,          // parts[0] is the condition, then come both values.
    Otherwise,   // parts[0], or parts[1] if that is missing.
    Call,        // `text` is the function, and the parts are its arguments. Without any, an `along` is about its rows themselves.
    Rows,        // The rows of the table `text` whose series are the parts, if there are any, within a cut, for which `condition` is true.
    ByKey,       // The row of the table `text` whose key are the parts, if it is within the cut.
  };
  Kind kind;
  Place place;
  std::string text = {};
  std::vector<NodePtr> parts = {};
  NodePtr upper = {};
  bool through = false;  // Whether `upper` itself belongs to it.
  NodePtr lower = {}, known = {};  // Of Rows and ByKey: the other bounds of a cut.
  bool from = false;               // Whether `lower` itself belongs to it.
  bool at = false;                 // `upper` is the only time that belongs to it.
  bool valid = false;              // Of Rows: the row that was valid at `lower` belongs to it, too, and
  NodePtr valid_for = {};          // how long a row is valid at most, or null.
  std::string_view lower_word = {}, upper_word = {};  // Of Between. Static.
  std::unique_ptr<Along> along = {};  // Of a Call, or null.
  bool distinct = false;              // Of a Call: `count(distinct x)`.
  NodePtr condition = {};             // Of a Call or Rows: what stands behind `where`.
  NodePtr over = {};                  // Of a Call in a measure: the name of the rows that it goes over, if it is used for those of another table.
  std::string alias = {};             // Of Rows: the name of one of them in the condition, or empty.
  std::shared_ptr<const Bare> bare = {};  // Of a name in a definition that has got its meaning: what stood there.
  bool accepted = false;               // Of an Otherwise in a definition. It was checked where it stands, and can be of no use where that is used.
  std::vector<Reading> readings = {};  // Of an Otherwise that could be read in several ways, as text for a message.
  // The levels below this one. The parser has a limit, so whoever walks a tree can call itself.
  std::size_t depth = 1;
  // For messages about brackets: the places of its first token, with its bracket, and of its operator in the line.
  std::size_t first = 0, sign = 0;
  bool bracketed = false;
};

enum class Role : uint8_t { Key, Series, Time };

struct TypeName {
  std::string name;
  Place place;
  bool optional = false;
  int precision = 0, scale = 0;  // Of a decimal.
  std::string zone = {};         // Of a date, or empty.
  Place zone_place = {};
};

struct InputColumn {
  std::string name;
  Place place;
  TypeName type;
};

// Of the column in this place. A column can have several.
struct ColumnRole {
  Role role;
  std::size_t column;
  Place place;
};

// Such as `define paid = price * size`, or `measure volume = sum(size)`: a name that a table hands on and that is none of its columns.
struct Definition {
  std::string name;
  Place place;
  bool measure;  // Whether it is a value of many rows.
  NodePtr body;
};

struct Input {
  std::string name;
  Place place;
  std::vector<InputColumn> columns = {};
  Places places = {};  // Of the columns.
  NodePtr known = {};  // When a row is known, such as `ts + 2 h`.
  std::vector<ColumnRole> roles = {};  // As they stand in the program. The order of a key is the order in a lookup.
  std::vector<Definition> definitions = {};
  std::size_t file = 0;  // As in Pattern.
};

struct Line {
  // Those behind Where stand at the end, in this order.
  enum class Kind : uint8_t { Let, Equation, Keep, Where, Having, Sort, First, Only };
  Kind kind;
  Place place;
  std::string name = {};
  NodePtr value = {};  // Not for Keep, Sort and Only. For First it is the number of rows.
  bool all = false;    // For Keep: all but `names`, and not just these.
  std::vector<std::pair<std::string, Place>> names = {};  // For First those behind `for each`.
  std::vector<std::pair<NodePtr, bool>> keys = {};        // For Sort: what puts the rows in order, and whether it goes down.
  bool hindsight = false;
};

// Such as `sym`, or `time start = floor(ts, 5 min)`.
struct GroupKey {
  std::string name;
  Place place;
  bool time = false;   // Whether the program says that this one is the time of the groups.
  NodePtr value = {};  // Null for a column of the source.
};

struct Pattern;
struct Table {
  enum class Kind : uint8_t { Rows, Groups, OneGroup };
  std::string name;
  Place place;
  Kind kind = Kind::Rows;
  std::string source = {};
  Place source_place = {};
  std::vector<GroupKey> keys = {};  // For Groups.
  NodePtr where = {};  // At the end of the header.
  bool hindsight = false;
  std::vector<Line> lines = {};
  std::vector<Definition> definitions = {};
  // Of `table minutes = bars(trades, 1 min)`: what is made, and what each of its parameters gets, or null for a default. Such a table has
  // nothing else until it is written out. Then `use` is the number of this use among the Uses, which all places in its text have.
  std::shared_ptr<const Pattern> pattern = {};
  Place pattern_place = {};
  std::vector<NodePtr> given = {};
  std::uint32_t use = 0;
  std::size_t file = 0;  // As in Pattern.
};

// A table with parameters, such as `table bars(T, width, value = price): each group of T by sym, start = floor(ts, width)`.
struct Pattern {
  struct Parameter {
    std::string name;
    Place place;
    NodePtr value = {};  // Its default, or null.
    bool table = false;  // Whether it stands for a table, and else for a value.
  };
  std::string name;
  Place place;
  std::size_t file = 0;  // The number of the file that has it, or 0 for the program itself.
  std::vector<Parameter> parameters = {};
  Table body = {};
  // What stood above it. The body knows no other tables and values of the program.
  Seen tables, constants;
  std::set<std::string, std::less<>> columns = {};  // Its columns and definitions that whoever reads the body sees in it.
  const Parameter* Find(std::string_view parameter) const {
    const auto at = std::ranges::find(parameters, parameter, &Parameter::name);
    return at == parameters.end() ? nullptr : &*at;
  }
};

// A name for a value in the whole program below it: a `let` in the first column, or a parameter, which has a type.
struct Constant {
  std::string name;
  Place place;
  std::optional<TypeName> type = {};
  NodePtr value = {};  // Of a parameter its default, or none.
  std::size_t file = 0;  // As in Pattern.
};

struct Program {
  std::vector<Constant> constants;
  std::vector<Input> inputs;
  std::vector<Table> tables;
  Place start = {};        // Of the program itself, behind the files that it uses.
  std::vector<Seen> seen;  // For each file the tables and values that it declares or takes from others.
};

// `uses` gets the uses of functions.
Program Parse(const Files& files, Uses& uses);

// Writes a body out where it is used: a copy, in which `at` gives what stands for each Parameter or Field.
class WrittenOut {
 public:
  using At = std::function<NodePtr(const Node&, WrittenOut&)>;
  // `accepted` says that the body has been checked where it stands. `tables` has the names of tables that stand for others in it, or is null. Only what is
  // a table for sure gets another name: a Table, a Source, Rows or a ByKey.
  using Names = std::map<std::string, std::string, std::less<>>;
  WrittenOut(Uses& uses, Use use, std::size_t most_levels, bool accepted, At at, const Names* tables = nullptr);
  // For the aggregates over the rows that the body is about: one more condition, and the name of these rows. Both can be null.
  NodePtr Body(const Node& body, const Node* also = nullptr, const Node* over = nullptr);
  // A copy of what the caller has written. That keeps its place.
  NodePtr Given(const Node& node);
  // A place in the body, as one of this use.
  Place Moved(Place place);
  // The number of this use.
  std::uint32_t use() const { return use_; }

 private:
  NodePtr Copy(const Node& node, bool given);

  Uses& uses_;
  const std::uint32_t use_;
  const std::size_t most_levels_;
  const bool accepted_;
  const At at_;
  const Names* const tables_;
  const Node *also_ = nullptr, *over_ = nullptr;
  std::size_t written_ = 0;
  std::unordered_map<std::uint32_t, std::uint32_t> moved_;
  std::unordered_map<const Node*, const Node*> copies_;
};
// The names of the tables that its parameters stand for. An argument that is null has its default.
WrittenOut::Names TablesOf(const Pattern& pattern, const std::vector<NodePtr>& arguments);
// The table that a use of a Pattern makes. `arguments` has one for each parameter. For a value its names have been settled.
Table WriteTable(const Table& use, const std::vector<NodePtr>& arguments, Uses& uses);
// How deep a tree can be on this thread.
std::size_t MostLevels();
// Sets the levels below a node whose parts are in place. Refuses it if there are more than so many.
NodePtr WithDepth(Node node, std::size_t most_levels);
// Ends the check with an internal error if a name in this body, of `name`, has not got its one meaning. It would get another one where the
// body is used, and the program would give wrong numbers. Only the name of a row in a condition stays, in front of a dot.
void NeedSettled(const Node& body, const std::string& name);
// Whether this is a function of many rows, such as `max(price - last(quotes of sym through ts).bid)`, that goes over those of the table itself.
bool OverItsRows(const Node& node);
}  // namespace quixote::sancho
