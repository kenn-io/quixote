// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <string_view>
#include "quixote/batch.h"

namespace quixote::detail {

// Casts between text and numbers, as DuckDB reads and writes them. A number may have a
// sign, a decimal point, an exponent and space around it. Parsing returns false for text
// that is not one or does not fit.

// Rounds halves away from zero, as a SQL CAST does.
bool ParseSqlInteger(std::string_view text, const Type& target, __int128& out);
// `round` is for SQL; Expr::Cast drops the digits beyond the scale.
bool ParseSqlDecimal(std::string_view text, const Type& target, bool round, __int128& out);
// true, t, yes, y and 1, and their opposites, in any case and with nothing around them.
bool ParseSqlBoolean(std::string_view text, bool& out);

// Each writes at most 48 bytes and returns how many.
size_t FormatDecimal(__int128 value, int scale, char* out);
// The shortest digits that read back as the same number: 0.1, 100000.0, 1e+16, nan.
size_t FormatFloat(double value, char* out);
size_t FormatFloat(float value, char* out);

}  // namespace quixote::detail
