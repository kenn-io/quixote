// SPDX-License-Identifier: MIT
// The words of Sancho, each list in one place. The parser and the checker use them, and so does whoever shows programs in color.
// What stands under "Later" belongs to the language, but the messages say that it is not supported yet.
#pragma once
#include <algorithm>
#include <array>
#include <string_view>

namespace quixote::sancho::words {
// No column, table or function can have such a name. All other words mean something only in their place.
inline constexpr auto kReserved = std::to_array<std::string_view>({
    "and", "or", "not", "if", "else", "otherwise", "is", "in", "like", "from", "after", "before",
    "through", "where", "within", "all", "of", "as", "true", "false", "missing", "present", "this"});

// Directly after a number.
inline constexpr auto kUnits = std::to_array<std::string_view>({
    "ns", "us", "ms", "s", "min", "h", "day", "days", "week", "weeks", "month", "months", "quarter", "quarters", "year", "years"});

inline constexpr auto kTypes = std::to_array<std::string_view>({"bool", "int", "decimal", "float", "text", "instant", "duration", "date", "time_of_day"});
inline constexpr auto kTypesLater = std::to_array<std::string_view>({"period"});

// At the beginning of a program's lines.
inline constexpr auto kDeclarations = std::to_array<std::string_view>({"input", "table", "let", "parameter", "function", "hindsight"});
inline constexpr auto kDeclarationsLater = std::to_array<std::string_view>({"use"});

// At the beginning of a line inside of a declaration.
inline constexpr auto kRoles = std::to_array<std::string_view>({"key", "series", "time"});
inline constexpr auto kRolesLater = std::to_array<std::string_view>({"order"});
inline constexpr auto kLines = std::to_array<std::string_view>({"let", "keep", "where", "known", "hindsight", "having", "sort", "first", "define", "measure"});
inline constexpr auto kLinesLater = std::to_array<std::string_view>({
    "expect"});

// Elsewhere, such as in `each group of trades by sym` or `last 20 rows of price`.
inline constexpr auto kInPlace = std::to_array<std::string_view>({"each", "one", "row", "group", "by", "except", "same", "at", "known", "rows", "last", "next", "history", "up", "to", "for", "down", "only", "valid"});
inline constexpr auto kInPlaceLater = std::to_array<std::string_view>({
    "pair", "every", "split", "when", "distinct"});

inline constexpr auto kFunctions = std::to_array<std::string_view>({
    "count", "sum", "mean", "min", "max", "median", "quantile", "std", "corr", "first", "last", "time_mean", "arg_min", "arg_max", "prior", "next", "exists",
    "abs", "sign", "mod", "floor", "ceil", "round", "sqrt", "exp", "ln", "log10", "least", "greatest", "float", "int", "decimal", "text",
    "length", "lower", "upper", "trim", "left", "right", "substring", "replace", "concat", "starts_with", "ends_with", "contains",
    "date", "time_of_day", "midnight", "instant", "year", "quarter", "month", "day", "weekday"});
// Those of many rows.
inline constexpr auto kFunctionsOfRows = std::to_array<std::string_view>({
    "count", "sum", "mean", "min", "max", "median", "quantile", "std", "corr", "first", "last", "time_mean", "arg_min", "arg_max"});
inline constexpr auto kFunctionsLater = std::to_array<std::string_view>({
    "single", "any", "every", "rank", "place", "decayed_mean"});

template <class Words>
constexpr bool Has(const Words& words, std::string_view word) {
  return std::ranges::find(words, word) != words.end();
}
constexpr bool Listed(std::string_view word) {
  return Has(kReserved, word) || Has(kDeclarations, word) || Has(kDeclarationsLater, word) || Has(kRoles, word) || Has(kRolesLater, word) ||
         Has(kLines, word) || Has(kLinesLater, word) || Has(kInPlace, word) || Has(kInPlaceLater, word);
}

// What the parser looks for: a word, or a sign such as a bracket. A word that stands in no list does not compile.
struct Word {
  std::string_view text;
  consteval Word(const char* literal) : text(literal) {
    if (text[0] >= 'a' && text[0] <= 'z' && !Listed(text)) throw "this word is in no list of words.h";
  }
};
}  // namespace quixote::sancho::words
