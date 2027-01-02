// SPDX-License-Identifier: MIT
#include "nested_text.h"

#include "cast_text.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"
#include "temporal.h"

#include <algorithm>
#include <charconv>
#include <string>

namespace quixote::detail {
namespace {
// Adds the values of one row after the other to a text.
class NestedWriter {
 public:
  NestedWriter(std::pmr::memory_resource* resource, size_t most, const QueryState* query)
      : text_(resource), most_(most), stop_(query, "cast of a nested value to text cancelled") {}

  // The text stays valid until the next call. Nothing if it is longer than the type can hold.
  std::optional<std::string_view> Write(const Type& type, const CellValue& value) {
    text_.clear();
    if (!Append(type, value)) return {};
    return text_;
  }

 private:
  // False as soon as it is too long.
  bool Append(const Type& type, const CellValue& value) {
    CheckStack();
    stop_.Add(64);
    if (!value.valid) {
      text_ += "NULL";
    } else if (type.is_list()) {
      text_ += '[';
      const auto size = ListSize(value.nested);
      const auto& item = type.fields().front().type;
      for (uint64_t i = 0; i < size; ++i) {
        if (i) text_ += ", ";
        if (!Append(item, ChildAt(type, value.nested, i))) return false;
      }
      text_ += ']';
    } else if (type.id() == TypeId::kMap) {
      text_ += '{';
      const auto size = ListSize(value.nested);
      const auto& entry = type.fields().front().type;
      for (uint64_t i = 0; i < size; ++i) {
        if (i) text_ += ", ";
        const auto pair = ChildAt(type, value.nested, i);
        if (!Append(entry.fields()[0].type, ChildAt(entry, pair.nested, 0))) return false;
        text_ += '=';
        if (!Append(entry.fields()[1].type, ChildAt(entry, pair.nested, 1))) return false;
      }
      text_ += '}';
    } else if (type.is_nested()) {
      // One without names is a row.
      const auto& fields = type.fields();
      const bool named = std::ranges::any_of(fields, [](const auto& field) { return !field.name.empty(); });
      text_ += named ? '{' : '(';
      for (size_t i = 0; i < fields.size(); ++i) {
        if (i) text_ += ", ";
        if (named) {
          AppendQuoted(fields[i].name);
          text_ += ": ";
        }
        if (!Append(fields[i].type, ChildAt(type, value.nested, i))) return false;
      }
      text_ += named ? '}' : ')';
    } else {
      const auto size = type.is_binary() ? FormattedBlobSize(value.text) : value.text.size();
      if (size > most_ - std::min(most_, text_.size())) return false;  // before anybody makes it
      AppendScalar(type, value);
    }
    return text_.size() <= most_;
  }

  void AppendScalar(const Type& type, const CellValue& value) {
    if (type.is_text()) return AppendText(value.text);
    if (type.is_binary()) {
      std::pmr::string bytes(FormattedBlobSize(value.text), '\0', text_.get_allocator());
      FormatBlob(value.text, bytes.data());
      return AppendText(bytes);
    }
    const auto bits = static_cast<int64_t>(value.number);
    char out[80];
    if (type == Type::Boolean) {
      text_ += bits ? "true" : "false";
    } else if (type.is_date() || type.has_unit()) {
      AppendText({out, FormatTemporal(bits, type, out)});  // A time has colons in it, and so quotes around it.
    } else if (type.id() == TypeId::Decimal128) {
      text_.append(out, FormatDecimal(value.number, type.scale(), out));
    } else if (type == Type::Float32) {
      text_.append(out, FormatFloat(static_cast<float>(FloatValue(bits, type)), out));
    } else if (type == Type::Float64) {
      text_.append(out, FormatFloat(FloatValue(bits, type), out));
    } else {
      const auto end = type == Type::UInt64 ? std::to_chars(out, out + sizeof(out), static_cast<uint64_t>(bits)).ptr : std::to_chars(out, out + sizeof(out), bits).ptr;
      text_.append(out, end);
    }
  }

  // With quotes only where a reader could take it for something else.
  void AppendText(std::string_view text) {
    stop_.Add(text.size());
    const auto space = [](char c) { return c == ' ' || (c >= '\t' && c <= '\r'); };
    const bool plain = !text.empty() && !space(text.front()) && !space(text.back()) && text.find_first_of(",'\"\\[]{}()=:") == text.npos &&
                       !std::ranges::equal(text, std::string_view("null"), {}, [](char c) { return static_cast<char>(c | 0x20); });
    if (plain) text_ += text;
    else AppendQuoted(text);
  }
  void AppendQuoted(std::string_view text) {
    text_ += '\'';
    for (const char c : text) {
      if (c == '\'' || c == '\\') text_ += '\\';
      text_ += c;
    }
    text_ += '\'';
  }

  std::pmr::string text_;
  const size_t most_;
  StopCheck stop_;
};
}  // namespace

Vector FormatNested(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                    uint64_t count, Selection selection) {
  const auto values = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  auto& out = scratch.slots[slot];
  out.ResetBuilt();
  out.strings.assign(count, {});
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  Vector result{.validity = out.validity.data(), .strings = out.strings.data()};
  NestedWriter writer(scratch.slots.get_allocator().resource(), expr.type.offset_width() == 8 ? INT64_MAX : INT32_MAX, scratch.query);
  for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
    const auto row = selection ? (*selection)[j] : j;
    bool failed = values.errors && bits::GetBit(values.errors, row);
    std::optional<std::string_view> text;
    if (!failed) {
      const auto value = CellAt(expr.left->type, values, row);
      if (!value.valid) continue;
      text = writer.Write(expr.left->type, value);
      if (!text && (expr.value & kCastTries)) continue;
      failed = !text;
    }
    bits::SetBitTo(out.validity.data(), row, true);
    if (failed) {
      bits::SetBitTo(out.errors.data(), row, true);
      result.errors = out.errors.data();
    } else {
      out.strings[row] = out.built.Copy(*text);
    }
  }
  return result;
}
}  // namespace quixote::detail
