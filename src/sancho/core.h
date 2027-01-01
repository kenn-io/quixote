// SPDX-License-Identifier: MIT
// What every Sancho program is written out into. All names are places in a list here, all types are known, and nothing is left
// that depends on how the program was written.
#pragma once
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "quixote/value.h"
#include "sancho/syntax.h"
#include "stack_guard.h"

namespace quixote::sancho {
struct Type {
  enum class Kind : uint8_t {
    Bool, Int, Decimal, Float, Text, Instant,
    Duration,  // Whole nanoseconds, as an int. No table of the engine has such a column.
    Date,      // Whole days since 1970.
    TimeOfDay,  // Nanoseconds since midnight, as an int until it is a column of the result.
    Period,    // Months and days. Only written out.
    Missing,  // Only for the word, until it is known what it stands beside.
  };
  Kind kind = Kind::Int;
  bool optional = false;  // Whether a value can be missing.
  int precision = 0, scale = 0;  // Of a Decimal: at most 38 digits, and how many of them stand after the point.

  std::string zone = {};  // Of a Date: where it has a beginning and an end, or empty.

  Type With(bool may_miss) const {
    auto type = *this;
    type.optional = may_miss;
    return type;
  }
};
std::string Name(Type::Kind kind);
std::string Name(const Type& type);  // With the digits of a decimal.

struct Value;
using ValuePtr = detail::TreePtr<const Value>;

// The rows that an aggregate goes along. Members are those of its group. All others are rows of its own table, in the order of that table:
// each of them takes the place of the current row in the parts of the aggregate.
struct Window {
  enum class Kind : uint8_t {
    Members,
    LastRows,  // The current row and those before it in its series, `length` in all.
    LastTime,  // The current row and those before it whose time is less than `length` nanoseconds earlier.
    History,   // The current row and all before it.
    NextRows,  // The `length` rows behind it.
    NextTime,  // Those behind it whose time is at most `length` nanoseconds later.
    Within,    // All rows with the same peers, or all if there are none.
    Other,     // Rows of another table, which a step says. The current row stays the same, and the parts read the others as Found.
  };
  Kind kind = Kind::Members;
  int64_t length = 0;
  bool full = false;      // Of LastRows: without that many rows there is no value.
  std::size_t peers = 0;  // How many parts say what the rows of a Within have in common. They stand behind the arguments.
};

struct Value {
  enum class Op : uint8_t {
    Literal,  // `text`
    Given,    // `text`, the value of a parameter. It counts as any value of its type, so that a program is right or wrong whatever is given.
              // Only a length of time in a cut, the size of a window, the share of a quantile, or the digits of a `round` go by what is given.
    Missing,
    Source,   // Column `index` of the source row, or in an aggregate and a group key of a member of the group.
    Key,      // The group key in place `index`, outside of an aggregate.
    Found,    // Column `index` of the row that the lookup in step `step` has found. Missing without such a row.
    Own,      // The value of step `step` of this table.
    ToFloat,    // Rounded once.
    ToDecimal,  // Of an int or a decimal with as many digits after the point or fewer. One that does not fit is an error.
    Minus, Add, Subtract, Multiply,  // Of two numbers of the type of the result, or for a decimal of ints and decimals. One that does not fit is an error.
    // A float, and missing if the second part is 0. Of two floats, or of ints and decimals: those are written as whole numbers of one unit, such as
    // 0.01, and rounded to floats first.
    Divide,
    Power,  // Of two floats. Missing for 0 to a negative power, and for a negative number to one that is not whole. So never to a whole one from 0 on.
    Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual, Like,  // Missing if a part is. NaN is the largest number, and equals itself.
    Same,     // As Equal, but always true or false: missing is the same as missing.
    In,       // Whether the first part equals one of the others. If none does and one is missing, it is missing.
    IsMissing, Not, And, Or,  // `and` and `or` stop at a part that settles them.
    If,       // parts[1] if parts[0] is true, or parts[2]. Only that one is computed.
    Otherwise,  // parts[0], or parts[1] if it is missing.
    Function,   // `text` names it, see functions.h.
    // Over the members of the group for which the part is there. A Count without a part counts them all, and a CountDistinct each value once. Any and
    // Every say whether the part is true for one, and whether it is false for none. Without any member a Count, a CountDistinct and a Sum are 0, an
    // Any is false and an Every true. The others are missing. A Mean is a float. First and Last go by the order of the members. ArgMin and ArgMax give parts[0]
    // for the least and the greatest parts[1], and of several the first one. Both parts have to be there.
    // The parts of a Quantile, a Std and a Corr are floats, and so is the result. A Quantile has the share of the values below it in `text`, from
    // 0 to 1, and lies between two values in proportion. A Std is that of a sample. It is missing for one row, and a Corr also where a part is the
    // same in all rows.
    // A TimeMean is one of floats, too, and only over rows of another table that is cut at an end. There the row that is valid at the start always
    // belongs to them. Each value counts from the time of its row, or the start, until the next row, or the end, and no longer than a row is valid. The
    // time of a missing one does not count. If no time does, it is the value of the last row if that is still valid at the end.
    Count, CountDistinct, Any, Every, Sum, Mean, Min, Max, Quantile, Std, Corr, First, Last, TimeMean, ArgMin, ArgMax,
    Prior, Next,  // The part, for the row that stands `index` places before or behind this one in its series.
  };
  Op op;
  Type type;
  std::size_t index = 0, step = 0;
  std::string text = {};
  std::vector<ValuePtr> parts = {};
  Window window = {};     // Of an aggregate.
  bool filtered = false;  // Whether the last part of an aggregate is a condition: only rows count for which it is true.
  Place place = {.line = 0};  // Of an operation that has no result for some values, or line 0.
  std::size_t nodes = 1;  // Of this and all below it. A part can stand in several places, and counts in each.
};

inline bool Aggregates(const Value& value) { return value.op >= Value::Op::Count && value.op <= Value::Op::ArgMax; }
// Whether an aggregate has a value without any row, too.
inline bool OfNothing(Value::Op op) { return op >= Value::Op::Count && op <= Value::Op::Sum; }
// Whether it depends on other rows of its own table.
inline bool LooksAlong(const Value& value) {
  return value.op == Value::Op::Prior || value.op == Value::Op::Next ||
         (Aggregates(value) && value.window.kind != Window::Kind::Members && value.window.kind != Window::Kind::Other);
}
inline bool OfOther(const Value& value) { return Aggregates(value) && value.window.kind == Window::Kind::Other; }
// How many parts of an aggregate are its arguments.
inline std::size_t Arguments(const Value& value) { return value.parts.size() - value.window.peers - value.filtered; }

// The last row of a table, in the order of its time, whose series are the same as `keys`, within a cut. Or the one row whose key they are,
// if it is within the cut. A second row with that key is an error. Each part of the cut can be null. One that is missing for a row lets
// nothing through.
struct Lookup {
  std::size_t table;
  bool by_key = false;
  bool of_member = false;  // Whether each member of a group looks for a row, before there are groups.
  bool many = false;       // All such rows for which `where` is true, for aggregates. Without `keys` those of all series.
  ValuePtr where = {};     // Reads the row as Found of this step. Can be null.
  std::vector<ValuePtr> keys = {};
  ValuePtr lower = {}, upper = {};      // Bounds of its time.
  bool from = false, through = false;   // Whether a row at these times counts.
  // Of many: the last row up to `lower` belongs to them, too, of those that the other bounds and `where` let through. None does if `upper` is before `lower`.
  bool valid = false;
  std::optional<int64_t> valid_for = {};  // How many nanoseconds before `lower` it can be at most.
  ValuePtr known = {};                  // The row has to be known by then.
  Place place = {};                     // For messages, with the usual form of such a lookup in the words of the program.
  std::string example = {};
};

// What a table computes for each of its rows, or for each group.
using Step = std::variant<ValuePtr, Lookup>;

struct Column {
  std::string name;
  Type type;
  Place place;     // Of an input.
  ValuePtr value;  // Of a table, from its source and its steps. Of a group key, from a member. Those are the first columns.
  bool hindsight = false;  // Whether it can depend on data that come after its row.
  bool from_all = false;   // Whether that was said about all columns together.
};

// What `define` or `measure` gives a name. In the body each column of the table is a Field, and no other name can change its meaning.
struct Defined {
  enum class Kind : uint8_t { Value, Row, Measure } kind;
  Place place;
  std::shared_ptr<const Node> body;
};

// A week, a month or another part of the calendar in a time zone.
struct Period {
  std::string length, zone;  // `length` is the text of a Period.
};

struct TableCore {
  enum class Kind : uint8_t { Input, Rows, Groups, OneGroup };
  Kind kind;
  std::string name;
  Place place;
  std::vector<Column> columns = {};
  Places places = {};  // Of the columns.
  // Places in `columns`. No two rows have the same `keys`; of an input nobody has checked that. Rows of one series stand in
  // one line, in the order of `time`. Those of one time are in the order of `ties`, and else as in the source.
  std::vector<std::size_t> keys = {}, series = {}, ties = {};
  // Whether there can be only one row, so that a lookup needs no key, and whether that one is always there.
  bool at_most_one = false, exactly_one = false;
  std::optional<std::size_t> time = {};
  bool clock = false;  // Whether a row is known `delay` nanoseconds after its `time`. Without it, `time` is only an order.
  int64_t delay = 0;
  // If this is set, each time is the beginning of such a period, and a row is known `delay` nanoseconds after the end of its period instead. Only a group
  // key `floor(…, 1 month)` sets it. Tables made from that one copy the time as it is, and no table has the rows of two others, so no other time can get in.
  // An input never has one, as nobody knows whether its dates are beginnings.
  std::optional<Period> period = {};
  // Constant: nothing in it changes with time, by assumption for an input. Timed: a row uses only what is known when it is, but for
  // the columns that are marked. Open: complete only at the end of the data.
  enum class Status : uint8_t { Constant, Timed, Open } status = Status::Constant;
  bool hindsight = false;  // Whether the program marks the whole table.
  int64_t multiple = 0;    // If not 0, all its times are whole multiples of so many nanoseconds since 1970.
  std::size_t source = 0;  // The place of a table above.
  // What has to be true for a row of the source, or for a member of a group, or it plays no part. Steps are computed only for rows that
  // are left, but for those that a condition reads.
  std::vector<ValuePtr> where = {};
  std::vector<Step> steps = {};  // Each reads only steps above it. One that nothing reads is not computed.

  // The end of a table, in this order. All values are steps.
  struct End {
    ValuePtr value;
    Place place;
    bool down = false;
  };
  std::vector<End> having = {};        // What has to be true for a finished row.
  std::vector<End> sort = {};          // Rows that are the same in these stay in their order. A missing value comes last, also downward.
  // Whether the rows are given out in the order of a `sort by`, of this table or of one that it is made from, row by row. Then `follows` says
  // whether they come in such an order from the source. Windows and lookups go by series and time all the same.
  bool sorted = false, follows = false;
  std::optional<int64_t> first = {};   // Only so many rows are left, or so many with the same values in the columns
  std::vector<std::size_t> for_each = {};  // in these places.
  Place first_place = {};
  // Names besides the columns, for whoever reads this table. They are written out where they are used, and stand nowhere else in the core.
  std::map<std::string, Defined, std::less<>> definitions = {};

  void Add(Column column);  // Its name is new here.
  std::optional<std::size_t> Find(std::string_view name) const;
};

// The tables stand below all that they read. The last one is the result.
using Core = std::vector<TableCore>;

// For a message: the names with commas. A table can have thousands, so it shows the first ones and how many there are.
std::string List(const std::vector<std::string>& names);

// The nearest number of a literal, whatever the locale. Infinite if there is none.
double NearestFloat(const std::string& text);

// Finds names and types, and refuses what has no meaning or looks into the future. `uses` gets those of definitions.
Core Check(Program program, Uses& uses, const std::map<std::string, quixote::Value>& params = {});
}  // namespace quixote::sancho
