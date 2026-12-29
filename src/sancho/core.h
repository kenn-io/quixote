// SPDX-License-Identifier: MIT
// What every Sancho program is written out into. All names are places in a list here, all types are known, and nothing is left
// that depends on how the program was written.
#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "sancho/syntax.h"
#include "stack_guard.h"

namespace quixote::sancho {
struct Type {
  enum class Kind : uint8_t {
    Bool, Int, Float, Text, Instant,
    Decimal,  // Only for a number that is written out, until it is known what it stands beside.
  };
  Kind kind = Kind::Int;
  bool optional = false;  // Whether a value can be missing.
};
std::string Name(Type::Kind kind);

struct Value;
using ValuePtr = detail::TreePtr<const Value>;

struct Value {
  enum class Op : uint8_t {
    Literal,  // `text`
    Source,   // Column `index` of the source row, or in an aggregate of a member of the group.
    Found,    // Column `index` of the row that the lookup in step `step` has found. Missing without such a row.
    Own,      // The value of step `step` of this table.
    ToFloat, Minus, Add, Subtract, Multiply,  // Of the parts, which are floats but for ToFloat.
    Count, Min, Max,  // Over the members of the group. A Count without a part counts them all.
  };
  Op op;
  Type type;
  std::size_t index = 0, step = 0;
  std::string text = {};
  std::vector<ValuePtr> parts = {};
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
Core Check(const Program& program);
}  // namespace quixote::sancho
