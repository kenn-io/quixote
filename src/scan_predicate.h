// SPDX-License-Identifier: MIT
#pragma once
#include "range_selection.h"
#include "string_ops.h"

namespace quixote::detail {
// Narrow can compare an encoded group key with a literal without evaluating a string expression.
struct TextComparison {
  size_t column;
  std::string_view literal;
  static std::optional<TextComparison> Bind(const BoundExpr& e) {
    if (e.op != Op::Equal && e.op != Op::NotEqual) return {};
    auto* field = e.left.get();
    auto* literal = e.right.get();
    if (field->op == Op::Literal) std::swap(field, literal);
    if (field->op != Op::Column || !field->type.has_byte_offsets() || literal->op != Op::Literal) return {};
    return TextComparison{field->column, literal->text};
  }
};

// Whether a condition asks which texts of a column come before or after a constant one, or are between two.
inline bool IsTextRange(const BoundExpr& e) {
  const auto texts = [](const BoundExpr& column) { return column.op == Op::Column && column.type.has_byte_offsets(); };
  if (e.op == Op::Between) return texts(*e.left) && e.right->op == Op::Literal && e.otherwise->op == Op::Literal;
  return (e.op == Op::Less || e.op == Op::LessEqual) &&
         ((texts(*e.left) && e.right->op == Op::Literal) || (texts(*e.right) && e.left->op == Op::Literal));
}

// Whether a condition compares two text columns. It reads each text through ReadString.
inline bool ComparesTexts(const BoundExpr& e) {
  return (e.op == Op::Equal || e.op == Op::NotEqual || e.op == Op::Less || e.op == Op::LessEqual) && e.left->op == Op::Column &&
         e.right->op == Op::Column && e.left->type.has_byte_offsets() && e.right->type.has_byte_offsets();
}

// Whether a condition only compares a text column with a text or with another one, or looks for NULL. SelectRows can do that with the
// numbers of dictionary entries too: see Dictionary in utf8.h.
inline bool WorksOnDictionary(const BoundExpr& e) {
  return TextComparison::Bind(e) || ComparesTexts(e) || IsTextRange(e) ||
         ((e.op == Op::IsNull || e.op == Op::IsNotNull) && e.left->op == Op::Column);
}

struct StringPredicate {
  const BoundExpr* expr = nullptr;
  size_t column = 0;
  bool negate = false;
  LikeLiterals literals{};
  LiteralSearch search = nullptr;
  // For comparisons with '', the length alone decides whether a value matches.
  std::optional<bool> require_empty{};
  static std::optional<StringPredicate> Bind(const BoundExpr&);
  bool Matches(std::string_view) const;
};

bool IsNonThrowingScanExpr(const BoundExpr&, Overflow overflow = Overflow::Fails);
// Whether the operator gives a part of its first operand, a text.
bool TakesPart(Op op);
void SplitScanConjunctions(BoundPlan&);
// One condition of one or more, as a balanced tree, so that many of them do not nest deeply.
std::shared_ptr<const BoundExpr> AllOf(std::span<const std::shared_ptr<const BoundExpr>> conditions);
// The conditions of a filter over rows in memory, with the simple ones on numbers before the first costly one on a text,
// as far as no error can appear or vanish by that. All others keep their order. Nothing if none moves. Not for a scan of
// a file: a condition on a text can cost nothing there, because the scan tests each entry of a dictionary once, and
// another column would have to be read first.
std::optional<std::vector<std::shared_ptr<const BoundExpr>>> OrderConditions(
    std::span<const std::shared_ptr<const BoundExpr>> conditions);
FilterRanges BindScanRanges(std::span<const std::shared_ptr<const BoundExpr>> predicates,
                           std::span<const Column> columns, uint64_t begin);
}
