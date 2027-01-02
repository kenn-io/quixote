// SPDX-License-Identifier: MIT
#pragma once
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "quixote/batch.h"
#include "quixote/expression.h"
#include "sql/ast.h"

namespace quixote::sql {

Type ParseSqlType(const ExprAst& cast_node);
bool IsNumeric(Type t);
std::chrono::sys_days ParseIsoDate(std::string_view text, Position pos);
// A timestamp literal: whole seconds since the epoch in UTC (after any offset),
// the fraction in nanoseconds and how many fraction digits were written.
struct ParsedTimestamp {
  int64_t seconds = 0;
  int64_t nanos = 0;
  int digits = 0;
  bool zoned = false;  // written with Z or a UTC offset
  int64_t offset_seconds = 0;  // the written offset, already subtracted from seconds
};
ParsedTimestamp ParseIsoTimestampParts(std::string_view text, Position pos);
// Ticks of `unit`; finer digits than the unit holds are truncated.
// apply_offset false keeps the written wall-clock time (an explicitly naive literal).
int64_t ParseTimestampTicks(std::string_view text, TimeUnit unit, Position pos, bool apply_offset = true);
// The unit of `type`, a timestamp or a time of day, or the next finer one that holds all digits of such a text.
TimeUnit UnitOfText(std::string_view text, const Type& type, Position pos);
// Whether such a timestamp is too far away for nanoseconds and has no digits that need them.
bool OnlyMicrosReach(std::string_view text, Position pos, bool apply_offset);
int64_t ParseTimeTicks(std::string_view text, TimeUnit unit, Position pos);  // 'HH:MM:SS[.f]'
double ParseSqlDouble(const std::string& text, Position pos);
int64_t ParseSqlInt64(std::string_view text, Position pos);

std::chrono::sys_days AddIntervalToDate(std::chrono::sys_days date, int64_t value, std::string_view unit, Position pos);
TimestampValue AddIntervalToTimestamp(TimestampValue ts, int64_t value, std::string_view unit, Position pos);

// Unifies two SQL types for binary operations, CASE arms, COALESCE, and set operations.
Type CommonSqlType(Type a, Type b, Position pos);
// The same for two different types of numbers. Nothing if it would need more than 38 digits.
std::optional<Type> CommonNumberType(const Type& a, const Type& b);
// Exact decimal type for an integer operand (e.g. Int32 -> Decimal128(10, 0)); nullopt otherwise.
std::optional<Type> IntegerAsDecimal(Type t);
// True unless a and b are decimal/integer types whose common decimal needs over 38 digits.
bool DecimalCommonFits(Type a, Type b);
// Fails if two fields of a struct have the same name but for its case. A table from outside can have them, but not a
// struct that is put together from several by the names.
void RequireDistinctFields(const Type& type, Position pos);

// Casts an expression to target type, handling SQL literal conversions (e.g. '1998-09-02' -> Date32).
Expr SqlCast(Expr expr, Type source_type, Type target_type, Position pos, const ExprAst* literal_ast = nullptr,
             bool try_cast = false);

// Evaluates a constant expression to a literal (or nullopt if NULL) using Quixote kernels.
std::optional<Expr> FoldConstant(const Session& session, Expr expr, Type target_type);
// Evaluates a constant scalar expression to a literal or TypedNull; returns nullopt if
// folding is skipped (nested type, oversized string, or a deferred runtime error).
std::optional<Expr> TryFoldConstant(const Session& session, Expr expr, Type target_type);
// The same for a list, struct or map. Its literal holds the bytes of AppendCell. No expression can read that, only
// TableOfLiterals.
std::optional<Expr> TryFoldNested(const Session& session, Expr expr, Type target_type);

// Converts a BoundParam to a Quixote Expr literal.
Expr ParamToExpr(const BoundParam& param);
// The value of a literal or a typed NULL.
Value ValueOf(const Expr& literal);

}  // namespace quixote::sql
