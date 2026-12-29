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
    Missing,  // Only for the word, until it is known what it stands beside.
  };
  Kind kind = Kind::Int;
  bool optional = false;  // Whether a value can be missing.
  int precision = 0, scale = 0;  // Of a Decimal: at most 38 digits, and how many of them stand after the point.

  Type With(bool may_miss) const { return {kind, may_miss, precision, scale}; }
};
std::string Name(Type::Kind kind);
std::string Name(const Type& type);  // With the digits of a decimal.

struct Value;
using ValuePtr = detail::TreePtr<const Value>;

struct Value {
  enum class Op : uint8_t {
    Literal,  // `text`
    Given,    // `text`, the value of a parameter. It counts as any value of its type, so that a program is right or wrong whatever is given.
    Missing,
    Source,   // Column `index` of the source row, or in an aggregate of a member of the group.
    Found,    // Column `index` of the row that the lookup in step `step` has found. Missing without such a row.
    Own,      // The value of step `step` of this table.
    ToFloat,    // Rounded once.
    ToDecimal,  // Of an int or a decimal with as many digits after the point or fewer. One that does not fit is an error.
    Minus, Add, Subtract, Multiply,  // Of two numbers of the type of the result, or for a decimal of ints and decimals. One that does not fit is an error.
    // A float, and missing if the second part is 0. Of two floats, or of ints and decimals: those are written as whole numbers of one unit, such as
    // 0.01, and rounded to floats first.
    Divide,
    Power,  // Of two floats. Missing for 0 to a negative power, and for a negative number to one that is not whole.
    Equal, NotEqual, Less, LessEqual, Greater, GreaterEqual, Like,  // Missing if a part is. NaN is the largest number, and equals itself.
    Same,     // As Equal, but always true or false: missing is the same as missing.
    In,       // Whether the first part equals one of the others. If none does and one is missing, it is missing.
    IsMissing, Not, And, Or,  // `and` and `or` stop at a part that settles them.
    If,       // parts[1] if parts[0] is true, or parts[2]. Only that one is computed.
    Otherwise,  // parts[0], or parts[1] if it is missing.
    Function,   // `text` names it, see functions.h.
    // Over the members of the group for which the part is there. A Count without a part counts them all. Without any, a Count and a Sum
    // are 0, and the others are missing. A Mean is a float.
    Count, Sum, Mean, Min, Max,
  };
  Op op;
  Type type;
  std::size_t index = 0, step = 0;
  std::string text = {};
  std::vector<ValuePtr> parts = {};
  std::size_t nodes = 1;  // Of this and all below it. A part can stand in several places, and counts in each.
};

// The last row of an input, in the order of its time, whose series are the same as `keys`, up to a time.
struct Lookup {
  std::size_t table;
  std::vector<ValuePtr> keys;
  ValuePtr upper;
  bool through;  // Whether a row at the time `upper` counts.
};

// What a table computes for each of its rows, or for each group.
using Step = std::variant<ValuePtr, Lookup>;

struct Column {
  std::string name;
  Type type;
  Place place;     // Of an input.
  ValuePtr value;  // Of a table, from its source and its steps. Of a group key, the column of the members.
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
  std::optional<std::size_t> time = {};
  bool clock = false;  // Whether a row is known at its `time`. Without it, `time` is only an order.
  std::size_t source = 0;  // The place of a table above.
  // What has to be true for a row of the source, or for a member of a group, or it plays no part. Steps are computed only for rows that
  // are left, but for those that a condition reads.
  std::vector<ValuePtr> where = {};
  std::vector<Step> steps = {};  // Each reads only steps above it. One that nothing reads is not computed.

  void Add(Column column);  // Its name is new here.
  std::optional<std::size_t> Find(std::string_view name) const;
};

// The tables stand below all that they read. The last one is the result.
using Core = std::vector<TableCore>;

// For a message: the names with commas. A table can have thousands, so it shows the first ones and how many there are.
std::string List(const std::vector<std::string>& names);

// The nearest number of a literal, whatever the locale. Infinite if there is none.
double NearestFloat(const std::string& text);

// Finds names and types, and refuses what has no meaning or looks into the future.
Core Check(const Program& program, const std::map<std::string, quixote::Value>& params = {});
}  // namespace quixote::sancho
