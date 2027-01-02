// SPDX-License-Identifier: MIT
#include "cast_text.h"
#include "kernels_visit.h"
#include "expression_reuse.h"
#include "list_apply.h"
#include "list_join.h"
#include "list_order.h"
#include "list_reduce.h"
#include "list_vector.h"
#include "nested_text.h"
#include "list_search.h"
#include "list_series.h"
#include "map_pack.h"
#include "nested.h"
#include "runtime.h"

namespace quixote::detail {
// Raw views borrow the invocation's input or scratch. Integer loads use memcpy
// because foreign Arrow buffers need not be aligned. Booleans in scratch use
// int64 lanes; packing is confined to materialized Arrow output.
Vector ColumnVector(const Type& type, const Column& column, uint64_t begin) {
  Vector::Kind kind;
  if (type.is_nested()) return {.validity = reinterpret_cast<const uint8_t*>(column.validity.data()),
      .offset = column.offset + begin, .nested_column = &column};
  switch (type.id()) {
    case TypeId::kLargeBinary: case TypeId::kLargeUtf8:
    case TypeId::Binary: case TypeId::Utf8: kind = Vector::Scalar; break;
    case TypeId::Boolean: kind = Vector::Bitmap; break;
    case TypeId::Date32: case TypeId::Int32: case TypeId::Float32: case TypeId::kTime32: kind = Vector::Integers32; break;
    case TypeId::Int8: kind = Vector::Int8; break;
    case TypeId::Int16: kind = Vector::Int16; break;
    case TypeId::UInt8: kind = Vector::UInt8; break;
    case TypeId::UInt16: kind = Vector::UInt16; break;
    case TypeId::UInt32: kind = Vector::UInt32; break;
    case TypeId::UInt64: kind = Vector::UInt64; break;
    case TypeId::Decimal128:
      kind = column.value_width == 4 ? Vector::Decimal32 : column.value_width == 8 ? Vector::Decimal64 : Vector::Decimal128;
      break;
    default: kind = Vector::Integers; break;
  }
  return {kind, column.values.data(), column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr,
          column.offset + begin, 0, nullptr, 0, type.has_byte_offsets() ? &column : nullptr};
}

StringPool::Entry StringPool::Copy(std::string_view text, size_t hash) {
  if (text.empty()) return {hash, 0, 0, 0};
  if (blocks_.empty() || text.size() >= UINT16_MAX || blocks_.back().size() - block_used_ < text.size()) {
    if (blocks_.size() > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "too many string blocks");
    // A key larger than half a block cannot share it with another of
    // its size. Reserve just its own bytes in that case.
    size_t capacity = text.size();
    if (capacity <= kLastBlock / 2) {
      const auto doubled = blocks_.empty() ? kFirstBlock : std::min(kLastBlock, 2 * blocks_.back().size());
      capacity = std::max(capacity, doubled);
    }
    blocks_.emplace_back(capacity);
    block_bytes_ += capacity;
    block_used_ = 0;
  }
  // Keep the block at its final size. Inserting through a polymorphic
  // allocator can otherwise construct each byte separately.
  const auto offset = static_cast<uint16_t>(block_used_);
  std::memcpy(blocks_.back().data() + block_used_, text.data(), text.size());
  block_used_ += text.size();
  return {hash, static_cast<uint32_t>(blocks_.size() - 1), offset,
          static_cast<uint16_t>(std::min<size_t>(UINT16_MAX, text.size()))};
}

int64_t StringPool::Append(std::string_view text, size_t hash) {
  if (pages_.empty() || pages_.back().size() == kPageSize) {
    auto& page = pages_.emplace_back();
    // Let the first page grow on demand for small pools.
    if (size_) page.reserve(kPageSize);
  }
  pages_.back().push_back(Copy(text, hash));
  if (text.size() > longest_) longest_ = text.size();
  bytes_ += text.size();
  return static_cast<int64_t>(size_++);
}

int64_t StringPool::Insert(std::string_view text, size_t hash, size_t slot) {
  if (size_ >= UINT32_MAX - 1) throw EngineError(ErrorCode::ResourceLimit, "too many distinct strings");
  // Appended strings also consume IDs, so widening can happen between grows
  // or alongside a grow. Strip tags before growing while slots_ is smaller.
  if (size_ >= ~tag_mask_) {
    for (auto& packed : slots_) packed &= ~tag_mask_;
    tag_mask_ = 0;
  }
  // The tag filters most collisions before touching the entries, so
  // leave three slots in eight free for linear probing.
  if (indexed_ >= slots_.size() / 8 * 5) {
    Grow();
    const auto mask = slots_.size() - 1;
    slot = hash & mask;
    while (slots_[slot]) slot = (slot + 1) & mask;
  }
  const auto id = Append(text, hash);
  slots_[slot] = static_cast<uint32_t>(id + 1) | (hash & tag_mask_);
  ++indexed_;
  return id;
}

size_t StringPool::GrowthBytes(size_t count) const {
  // Pages and blocks never move, but the lists of them and the slots do. What
  // doubles more than once ends beside the last one it replaced.
  const auto pages = count / kPageSize + 2;
  size_t bytes = pages * kPageSize * sizeof(Entry);
  bytes += 3 * (pages_.size() + pages) * sizeof(pages_[0]) + 3 * (blocks_.size() + count) * sizeof(blocks_[0]);
  if (indexed_ + count >= slots_.size() / 8 * 5) bytes += 6 * (indexed_ + count) * sizeof(slots_[0]);
  return bytes;
}

void StringPool::InternAll(std::span<const std::string_view> texts, std::span<const uint64_t> hashes) {
  constexpr size_t kAhead = 64, kLarge = 4096;
  for (size_t first = 0; first < texts.size(); first += kAhead) {
    const auto count = std::min(kAhead, texts.size() - first);
    if (size_ >= kLarge) {
      // Each step needs what the one before has loaded: the slot, then the entry, then the bytes of its string.
      std::array<uint32_t, kAhead> places;
      for (size_t i = 0; i < count; ++i) PrefetchSlot(hashes[first + i]);
      for (size_t i = 0; i < count; ++i) places[i] = PrefetchCandidate(hashes[first + i]);
      for (size_t i = 0; i < count; ++i)
        if (places[i]) {
          const auto known = Get(places[i] - 1);
          __builtin_prefetch(known.data(), 0, 1);
          if (known.size() > 64) __builtin_prefetch(known.data() + 64, 0, 1);
        }
    }
    for (size_t i = 0; i < count; ++i) Intern(texts[first + i], hashes[first + i]);
  }
}

void StringPool::Grow() {
  std::pmr::vector<uint32_t> slots(slots_.empty() ? 32 : CheckedSize(slots_.size(), 2), slots_.get_allocator());
  const auto mask = slots.size() - 1;
  auto place = [&](uint32_t id, size_t hash) {
    auto slot = hash & mask;
    while (slots[slot]) slot = (slot + 1) & mask;
    slots[slot] = id | (hash & tag_mask_);
  };
  if (indexed_ == size_) {
    // All entries have slots. Read their hashes in insertion order.
    uint32_t id = 0;
    for (const auto& page : pages_) {
      for (const auto& entry : page) place(++id, entry.hash);
    }
  } else {
    // Appended strings must stay out of the index.
    for (const auto packed : slots_) {
      const auto id = packed & ~tag_mask_;
      if (id) place(id, At(id - 1).hash);
    }
  }
  slots_.swap(slots);
}

char* BuiltText::Allocate(size_t size) {
  if (blocks_.empty() || blocks_.back().capacity() - blocks_.back().size() < size) {
    const auto next = NextRoom();
    blocks_.emplace_back().reserve(std::max(next, size));
  }
  // The block has room, so growing it does not move it.
  auto& block = blocks_.back();
  const auto at = block.size();
  block.resize(at + size);
  return block.data() + at;
}

void BuiltText::Clear(size_t keep) {
  if (blocks_.empty()) return;
  for (const auto& block : blocks_) forgotten_ += block.size();
  // The last block is the largest of the doubling ones. One made for a single long string is not kept.
  if (blocks_.back().capacity() > keep) {
    blocks_.clear();
    return;
  }
  if (blocks_.size() > 1) {
    std::swap(blocks_.front(), blocks_.back());
    blocks_.resize(1);
  }
  blocks_.front().clear();
}

namespace {
bool HasError(const Vector& value, uint64_t row) noexcept {
  return value.errors && bits::GetBit(value.errors, row);
}
bool ValuesEqual(const Type& lt, const Vector& lv, const Type& rt, const Vector& rv, uint64_t row) {
  if (lt.is_nested()) return CellsEqual(lt, CellAt(lt, lv, row), CellAt(rt, rv, row));
  if (lt.has_byte_offsets()) return *ReadString(lv, row) == *ReadString(rv, row);
  if (lt.is_floating()) return FloatCompare(FloatValue(ReadLane(lv, row), lt), FloatValue(ReadLane(rv, row), rt)) == 0;
  if (lt.id() == TypeId::Decimal128)
    return CompareDecimal(ReadLane(lv, row), lt.scale(), ReadLane(rv, row), rt.scale()) == 0;
  return ReadLane(lv, row) == ReadLane(rv, row);
}
}  // namespace

std::optional<uint64_t> FirstError(const Vector& left, const Vector& right, uint64_t count,
                                   Selection selection, bool strict) {
  if (!left.errors && !right.errors) return std::nullopt;
  const auto failed = [&](uint64_t row) {
    return (!strict || (IsValid(left, row) && IsValid(right, row))) &&
           (HasError(left, row) || HasError(right, row));
  };
  if (selection) {
    for (auto row : *selection) if (failed(row)) return row;
  } else {
    for (uint64_t row = 0; row < count; ++row) if (failed(row)) return row;
  }
  return std::nullopt;
}

std::string FailureMessage(const BoundExpr& expr) {
  if (expr.op == Op::Assert) return expr.text;
  const bool wide = expr.op == Op::WideTicks;
  if (wide && expr.value == static_cast<int64_t>(Op::Divide) && !expr.right->type.is_duration())
    return "invalid division of a length of time: division by zero, or the result does not fit into " + expr.type.ToString();
  if (wide && expr.value != static_cast<int64_t>(Op::Modulo) && expr.value != static_cast<int64_t>(Op::IntDivide))
    return "a time or a length of time does not fit into " + expr.type.ToString();
  if (expr.op == Op::Modulo || (wide && expr.value == static_cast<int64_t>(Op::Modulo))) return "invalid modulo: division by zero or operand overflow";
  if (expr.op == Op::IntDivide || wide) return "invalid integer division: division by zero or operand overflow";
  if (!expr.part_casts.empty()) {
    const auto converts = [](const auto& cast) { return cast->op != Op::CastPart && cast->op != Op::TypedNull; };
    if (std::ranges::count_if(expr.part_casts, converts) == 1)
      return FailureMessage(**std::ranges::find_if(expr.part_casts, converts));
    return "invalid cast: a value cannot be converted to " + expr.type.ToString();
  }
  if (expr.op == Op::Concat) return "concatenated text exceeds the output offset limit";
  if (expr.op == Op::Replace) return "replacement text exceeds the output offset limit";
  if (expr.op == Op::ListReduce)
    return expr.type.integer_bits() || expr.type.is_duration() ? kIntegerSumOverflow : expr.type.has_byte_offsets() ? "joined text exceeds the output offset limit" : "decimal sum overflow";
  if (expr.op == Op::FormatNested) return "the text of a nested value exceeds the output offset limit";
  if (expr.op == Op::Cast) return "cast overflow: a value does not fit " + expr.type.ToString();
  if (expr.op == Op::ParseInteger || expr.op == Op::ParseFloat32 || expr.op == Op::ParseTemporal ||
      expr.op == Op::ParseDecimal || expr.op == Op::ParseBoolean)
    return "invalid cast: a string cannot be converted to " + expr.type.ToString();
  if (expr.op == Op::ParseBlob || expr.op == Op::DecodeUtf8)
    return (expr.op == Op::ParseBlob ? std::string(kInvalidBlobText) : "invalid cast: the bytes are not valid UTF-8") +
           (expr.type.offset_width() < expr.left->type.offset_width() ? "; or a value is too long for " + expr.type.ToString() : "");
  if (expr.type.id() == TypeId::Decimal128 || (expr.left && expr.left->type.id() == TypeId::Decimal128))
    return "decimal arithmetic overflow";
  if (expr.type.is_nested()) return "nested expression overflow";
  if (expr.op == Op::Round || expr.op == Op::RoundEven)
    return std::string(expr.op == Op::Round ? "round" : "round_even") + " overflow: a result does not fit " + expr.type.ToString();
  if (expr.op == Op::LPad || expr.op == Op::RPad)
    return "insufficient padding or string expression overflow";
  if (expr.op == Op::LikeExpr) return "LIKE pattern ends with incomplete ESCAPE sequence";
  if (expr.op == Op::Chr) return "invalid Unicode code point in chr";
  if (expr.op == Op::ShiftLeft)
    return "left shift out of range: it would lose bits of " + expr.type.ToString() + ", or its value or count is negative";
  if (expr.can_overflow && !expr.text.empty()) return "a time or a length of time does not fit into " + expr.text;
  if (expr.can_overflow) {
    const auto* const name = expr.op == Op::Add ? "+" : expr.op == Op::Multiply ? "*" : "-";
    return std::string("integer overflow: a result of ") + name + " does not fit into " + expr.type.ToString() +
           "; cast the operands to a larger type or a decimal first";
  }
  if (expr.op == Op::Gcd || expr.op == Op::Lcm) return "gcd or lcm out of the range of int64";
  if (expr.op == Op::Strptime) return "strptime: a string does not match the format '" + expr.text + "'";
  if (expr.op == Op::AtTimeZone) return "a timestamp in the time zone '" + expr.text + "' is out of range";
  if (expr.op == Op::MakeDate) return "make_date: a year, month or day is out of range";
  if (expr.op == Op::MakeTime) return "make_time: an hour, minute or second is out of range";
  if (expr.type.has_byte_offsets()) return "string expression overflow";
  return "expression overflow";
}

void ThrowFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                  uint64_t begin, uint64_t count, uint64_t row) {
  uint64_t eval_count = count;
  uint64_t eval_row = row;
  if (scratch.reuse) scratch.reuse->End();
  const auto fails = [&](const BoundExpr& operand, bool single_row) {
    scratch.next = 0;
    const uint64_t c = single_row ? 1 : eval_count;
    const uint64_t r = single_row ? 0 : eval_row;
    const uint32_t rows[1] = {static_cast<uint32_t>(r)};
    return HasError(Evaluate(scratch, operand, batch, begin, c, Selection(rows)), r);
  };
  // The operands of an operator in the order it reads them: a CASE reads its
  // ELSE last, after every WHEN and THEN.
  const auto operand = [](auto& of, size_t index) -> decltype(&of.left) {
    if (index == 0) return &of.left;
    if (index == 1) return &of.right;
    if (index - 2 < of.fields.size()) return &of.fields[index - 2];
    return index - 2 == of.fields.size() ? &of.otherwise : nullptr;
  };
  const auto* place = &expr.place;
  for (const BoundExpr* failed = &expr;;) {
    if (failed->place.text) place = &failed->place;
    const BoundExpr* first = nullptr;
    const BoundExpr* cause = nullptr;
    bool first_single = false;
    bool cause_single = false;
    for (size_t i = 0; !cause && operand(*failed, i); ++i) {
      const auto& candidate = *operand(*failed, i);
      const bool single = (eval_count == 1 && eval_row == 0) ||
                          (failed->op == Op::ListVector && candidate && IsPureConstantList(*candidate));
      if (!candidate || !fails(*candidate, single)) continue;
      if (!first) {
        first = candidate.get();
        first_single = single;
      }
      // An operator can discard an operand's failure, as CASE does for a branch
      // it does not take. The operand is the cause if the operator succeeds
      // with a constant in its place.
      const bool nested = candidate->type.is_nested();  // Its constant can only be NULL.
      auto without = *failed;
      *operand(without, i) = std::make_shared<BoundExpr>(BoundExpr{nested ? Op::TypedNull : Op::Literal, candidate->type, nested});
      if (!fails(without, false)) {
        cause = candidate.get();
        cause_single = single;
      }
    }
    if (!first && failed->op == Op::ListApply) ThrowElementFailure(scratch, *failed, batch, begin, eval_count, eval_row);
    // Without a single cause, as when two operands that are both used fail, name the first.
    if (!first) {
      if (failed->op == Op::MapPack) ThrowAt(*place, ErrorCode::Invalid, MapFailure(scratch, *failed, batch, begin, eval_count, eval_row));
      if (failed->op == Op::ListVector) ThrowAt(*place, ErrorCode::Invalid, ListVectorFailure(scratch, *failed, batch, begin, eval_count, eval_row));
      const bool too_long = failed->op == Op::Concat || failed->op == Op::Replace || failed->op == Op::FormatNested || (failed->op == Op::ListReduce && failed->type.has_byte_offsets());
      ThrowAt(*place, too_long ? ErrorCode::ResourceLimit : ErrorCode::Invalid, FailureMessage(*failed));
    }
    if (cause ? cause_single : first_single) {
      eval_count = 1;
      eval_row = 0;
    }
    failed = cause ? cause : first;
  }
}

namespace {
Vector Compute(KernelScratch&, const BoundExpr&, std::span<const Column>, uint64_t begin, uint64_t count,
               Selection, bool narrow_decimals);
}

Vector Evaluate(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                uint64_t begin, uint64_t count, Selection selection, bool narrow_decimals) {
  CheckStack();
  if (expr.op == Op::Literal) {
    if (expr.type.id() == TypeId::Decimal128) return {.kind = Vector::DecimalScalar, .decimal = expr.decimal};
    if (expr.type == Type::UInt64) return {.kind = Vector::DecimalScalar, .decimal = static_cast<uint64_t>(expr.value)};
    return {.scalar = expr.value, .string_literal = expr.text};
  }
  if (expr.op == Op::Column) return ColumnVector(expr.type, batch[expr.column], begin);
  // This depends on the cast around it and not only on the rows, so it is never kept.
  if (expr.op == Op::CastPart) return scratch.parts[expr.column];
  const auto compute = [&] { return Compute(scratch, expr, batch, begin, count, selection, narrow_decimals); };
  if (scratch.reuse) {
    const auto id = scratch.reuse->Repeats(expr, {begin, count, selection, narrow_decimals});
    if (id != RepeatedParts::kNone) return scratch.reuse->Get(scratch, id, compute);
  }
  return compute();
}

namespace {
Vector Compute(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
               uint64_t begin, uint64_t count, Selection selection, bool narrow_decimals) {
  if (++scratch.evaluated % 1024 == 0 && scratch.query && scratch.query->IsTerminal())
    throw EngineError(ErrorCode::Cancelled, "query cancelled");
  const auto slot = scratch.next++;
  if (slot == scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  if (scratch.slots[slot].keeps) scratch.slots[slot].keeps.reset();
  if (expr.op == Op::Unreadable) throw EngineError(ErrorCode::NotImplemented, expr.text);
  if (expr.op == Op::TypedNull) {
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    Vector result;
    result.validity = out.validity.data();
    if (expr.type.is_nested()) {
      if (!out.nested)
        out.nested = std::allocate_shared<NestedScratch>(
            std::pmr::polymorphic_allocator<NestedScratch>(scratch.slots.get_allocator().resource()),
            scratch.slots.get_allocator().resource());
      out.nested->rows.assign(count, {});
      result.nested_rows = out.nested->rows.data();
    } else if (expr.type.has_byte_offsets()) {
      out.strings.assign(count, {});
      result.strings = out.strings.data();
    } else if (expr.type.id() == TypeId::Decimal128) {
      result.kind = Vector::DecimalScalar;
    } else if (expr.type == Type::UInt64) {
      result.kind = Vector::DecimalScalar;
    }
    return result;
  }
  if (expr.op == Op::LookUpKey) {
    const auto& key = *expr.left;
    auto result = Evaluate(scratch, key, batch, begin, count, selection, narrow_decimals);
    if (!result.errors) return result;
    // Only the last step may leave the type. An operand that failed has no value at all, and the key could fit again after it. A pass over the
    // plan can have put more into an operand than there was when the key was made, so this looks at what is there now.
    const auto a = Evaluate(scratch, *key.left, batch, begin, count, selection, narrow_decimals);
    const auto b = key.right ? Evaluate(scratch, *key.right, batch, begin, count, selection, narrow_decimals) : Vector{};
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    bool failed = false;
    for (size_t j = 0; j < (selection ? selection->size() : count); ++j) {
      const auto row = selection ? (*selection)[j] : j;
      const bool no_value = HasError(a, row) || HasError(b, row);
      bits::SetBitTo(out.errors.data(), row, no_value);
      bits::SetBitTo(out.validity.data(), row, no_value || (IsValid(result, row) && !HasError(result, row)));
      failed |= no_value;
    }
    result.validity = out.validity.data();
    result.offset = 0;
    result.errors = failed ? out.errors.data() : nullptr;
    return result;
  }
  if (expr.op == Op::InExprs) {
    std::optional<Vector> eval_left;
    std::pmr::vector<std::optional<Vector>> eval_cands(scratch.slots.get_allocator().resource());
    if (expr.left->type.is_nested()) {
      if (auto result = TryEvaluateNestedIn(scratch, slot, expr, batch, begin, count, selection, eval_left, eval_cands)) {
        scratch.next = slot + 1;
        return *result;
      }
    }
    const auto left = eval_left ? *eval_left : Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    std::pmr::vector<Vector> candidates(scratch.slots.get_allocator().resource());
    candidates.reserve(expr.fields.size());
    for (size_t k = 0; k < expr.fields.size(); ++k)
      candidates.push_back(k < eval_cands.size() && eval_cands[k]
                               ? *eval_cands[k]
                               : Evaluate(scratch, *expr.fields[k], batch, begin, count, selection, narrow_decimals));
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    Vector result{Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data()), out.validity.data()};
    const auto lhs_type = expr.left->type;
    const bool nested = lhs_type.is_nested();
    const bool text = lhs_type.has_byte_offsets();
    const bool floating = lhs_type.is_floating();
    const bool decimal = lhs_type.id() == TypeId::Decimal128;
    const auto rows = selection ? selection->size() : count;
    for (size_t j = 0; j < rows; ++j) {
      const auto row = selection ? (*selection)[j] : j;
      // Same result as (p = c1) OR (p = c2) ...: in each comparison a NULL operand (without
      // an error) gives NULL and masks the other side's error; otherwise an error on either
      // side is an error. OR then reports any error, else TRUE, else NULL, else FALSE.
      const bool p_error = HasError(left, row);
      const bool p_null = !p_error && !IsValid(left, row);
      bool failed = false, matched = false, has_null = false;
      for (size_t k = 0; k < candidates.size(); ++k) {
        const auto& c = candidates[k];
        const bool c_error = HasError(c, row);
        if (p_null || (!c_error && !IsValid(c, row))) { has_null = true; continue; }
        if (p_error || c_error) { failed = true; break; }
        if (matched) continue;
        bool eq = false;
        if (nested) eq = CellsEqual(lhs_type, CellAt(lhs_type, left, row), CellAt(expr.fields[k]->type, c, row));
        else if (text) eq = *ReadString(left, row) == *ReadString(c, row);
        else if (floating) eq = FloatCompare(FloatValue(ReadLane(left, row), lhs_type), FloatValue(ReadLane(c, row), expr.fields[k]->type)) == 0;
        else if (decimal) eq = CompareDecimal(ReadLane(left, row), lhs_type.scale(), ReadLane(c, row), expr.fields[k]->type.scale()) == 0;
        else eq = ReadLane(left, row) == ReadLane(c, row);
        matched = eq;
      }
      const bool p_valid = !p_null;
      if (failed) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
        bits::SetBitTo(out.validity.data(), row, true);
      } else if (!p_valid) {
        bits::SetBitTo(out.validity.data(), row, false);
      } else if (matched) {
        out.values[row] = 1;
        bits::SetBitTo(out.validity.data(), row, true);
      } else {
        out.values[row] = 0;
        bits::SetBitTo(out.validity.data(), row, !has_null);
      }
    }
    scratch.next = slot + 1;
    return result;
  }
  if (expr.op == Op::OrNull) {
    auto result = Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    if (!result.errors) return result;
    auto& validity = scratch.slots[slot].validity;
    validity.assign((result.offset + count + 7) / 8, 0);
    for (uint64_t row = 0; row < count; ++row) bits::SetBitTo(validity.data(), result.offset + row, IsValid(result, row) && !HasError(result, row));
    result.validity = validity.data();
    result.errors = nullptr;
    return result;
  }
  if (expr.op == Op::Fails) {
    const auto left = Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    for (uint64_t row = 0; left.errors && row < count; ++row) out.values[row] = HasError(left, row);
    scratch.next = slot + 1;
    return {Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
  }
  if (expr.op == Op::Assert) {
    const auto left = Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    auto& out = scratch.slots[slot];
    out.values.assign(count, 1);
    out.errors.assign((count + 7) / 8, 0);
    Vector result{Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
    const auto rows = selection ? selection->size() : count;
    for (size_t j = 0; j < rows; ++j) {
      const auto row = selection ? (*selection)[j] : j;
      if (HasError(left, row) || !IsValid(left, row) || !ReadLane(left, row)) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
      }
    }
    scratch.next = slot + 1;
    return result;
  }
  if (expr.op == Op::ConcatWs) {
    const auto sep = Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    std::pmr::vector<Vector> parts(scratch.slots.get_allocator().resource());
    parts.reserve(expr.fields.size());
    for (const auto& field : expr.fields)
      parts.push_back(Evaluate(scratch, *field, batch, begin, count, selection, narrow_decimals));
    auto& out = scratch.slots[slot];
    const auto rows = selection ? selection->size() : count;
    out.strings.assign(count, std::string_view{});
    out.ResetBuilt();
    if (expr.nullable) out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    Vector result;
    result.strings = out.strings.data();
    if (expr.nullable) result.validity = out.validity.data();
    const size_t max_bytes = expr.type.offset_width() == 8 ? INT64_MAX : INT32_MAX;
    for (size_t j = 0; j < rows; ++j) {
      const auto row = selection ? (*selection)[j] : j;
      bool failed = HasError(sep, row);
      bool valid = !failed && IsValid(sep, row);
      if (valid) {
        const auto sep_sv = *ReadString(sep, row);
        auto& buf = out.building;
        buf.clear();
        bool written = false;
        for (const auto& p : parts) {
          if (HasError(p, row)) { failed = true; break; }
          if (!IsValid(p, row)) continue;
          const auto part_sv = *ReadString(p, row);
          const size_t extra = (written ? sep_sv.size() : 0) + part_sv.size();
          if (extra > max_bytes - buf.size()) { failed = true; break; }
          if (written) buf.append(sep_sv.data(), sep_sv.size());
          buf.append(part_sv.data(), part_sv.size());
          written = true;
        }
        if (!failed) out.strings[row] = out.built.Copy(buf);
      }
      if (failed) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
      }
      if (result.validity) bits::SetBitTo(out.validity.data(), row, valid || failed);
    }
    scratch.next = slot + 1;
    return result;
  }
  if (expr.op == Op::IsDistinctFrom) {
    std::optional<Vector> eval_left, eval_right;
    if (expr.left->type.is_nested()) {
      if (auto result = TryEvaluateNestedDistinct(scratch, slot, expr, batch, begin, count, selection, eval_left, eval_right)) {
        scratch.next = slot + 1;
        return *result;
      }
    }
    const auto left = eval_left ? *eval_left : Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    const auto right = eval_right ? *eval_right : Evaluate(scratch, *expr.right, batch, begin, count, selection, narrow_decimals);
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    if (left.errors || right.errors) out.errors.assign((count + 7) / 8, 0);
    Vector result{Vector::Integers, reinterpret_cast<const std::byte*>(out.values.data())};
    const auto rows = selection ? selection->size() : count;
    const bool negated = expr.value != 0;
    for (size_t j = 0; j < rows; ++j) {
      const auto row = selection ? (*selection)[j] : j;
      const bool l_err = HasError(left, row);
      const bool r_err = HasError(right, row);
      if (l_err || r_err) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
        continue;
      }
      const bool l_valid = IsValid(left, row);
      const bool r_valid = IsValid(right, row);
      bool eq = false;
      if (!l_valid && !r_valid) eq = true;
      else if (l_valid && r_valid) eq = ValuesEqual(expr.left->type, left, expr.right->type, right, row);
      out.values[row] = negated ? (eq ? 1 : 0) : (eq ? 0 : 1);
    }
    scratch.next = slot + 1;
    return result;
  }
  if (expr.op == Op::SimpleCase && !expr.type.is_nested()) {
    if (expr.left->type.is_nested()) {
      auto result = EvaluateNestedSimpleCase(scratch, slot, expr, batch, begin, count, selection, narrow_decimals);
      if (!expr.type.has_byte_offsets()) scratch.next = slot + 1;
      return result;
    }
    const auto op_vec = Evaluate(scratch, *expr.left, batch, begin, count, selection, narrow_decimals);
    const auto else_vec = Evaluate(scratch, *expr.otherwise, batch, begin, count, selection, narrow_decimals);
    std::pmr::vector<Vector> vecs(scratch.slots.get_allocator().resource());
    vecs.reserve(expr.fields.size());
    bool any_errors = op_vec.errors || else_vec.errors;
    for (const auto& field : expr.fields) {
      vecs.push_back(Evaluate(scratch, *field, batch, begin, count, selection, narrow_decimals));
      any_errors = any_errors || vecs.back().errors;
    }
    auto& out = scratch.slots[slot];
    const bool string = expr.type.has_byte_offsets();
    const bool decimal = expr.type.id() == TypeId::Decimal128;
    Vector result;
    if (string) {
      out.strings.assign(count, std::string_view{});
      result.strings = out.strings.data();
    } else if (decimal) {
      out.decimals.resize(count);
      result.kind = Vector::Decimal128;
      result.values = reinterpret_cast<const std::byte*>(out.decimals.data());
    } else {
      out.values.resize(count);
      result.kind = expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers;
      result.values = reinterpret_cast<const std::byte*>(out.values.data());
    }
    if (expr.nullable) {
      out.validity.assign((count + 7) / 8, 0);
      result.validity = out.validity.data();
    }
    if (decimal || any_errors) out.errors.assign((count + 7) / 8, 0);
    const size_t arms = vecs.size() / 2;
    const auto rows = selection ? selection->size() : count;
    for (size_t j = 0; j < rows; ++j) {
      const auto row = selection ? (*selection)[j] : j;
      const bool op_err = HasError(op_vec, row);
      const bool op_null = !op_err && !IsValid(op_vec, row);
      bool failed = false;
      const Vector* winner = nullptr;
      const Type* winner_type = nullptr;
      for (size_t k = 0; k < arms; ++k) {
        const auto& w = vecs[2 * k];
        const bool w_err = HasError(w, row);
        const bool w_null = !w_err && !IsValid(w, row);
        if (op_null || w_null) continue;
        if (op_err || w_err) { failed = true; break; }
        if (ValuesEqual(expr.left->type, op_vec, expr.fields[2 * k]->type, w, row)) {
          winner = &vecs[2 * k + 1];
          winner_type = &expr.fields[2 * k + 1]->type;
          break;
        }
      }
      if (!failed && !winner) {
        winner = &else_vec;
        winner_type = &expr.otherwise->type;
      }
      bool valid = false;
      if (!failed) {
        if (HasError(*winner, row)) {
          failed = true;
        } else if (IsValid(*winner, row)) {
          valid = true;
          if (string) {
            out.strings[row] = *ReadString(*winner, row);
          } else if (decimal) {
            const auto value = ReadLane(*winner, row);
            if (value == 0 || winner_type->scale() == expr.type.scale()) out.decimals[row] = value;
            else failed = !ConvertNumeric(value, *winner_type, expr.type, out.decimals[row]);
          } else {
            out.values[row] = static_cast<int64_t>(ReadLane(*winner, row));
          }
        }
      }
      if (failed) {
        bits::SetBitTo(out.errors.data(), row, true);
        result.errors = out.errors.data();
      }
      if (result.validity) bits::SetBitTo(out.validity.data(), row, valid || failed);
    }
    if (!string) scratch.next = slot + 1;
    return result;
  }
  if (expr.op == Op::Series) return MakeSeriesLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.type.is_nested() && (expr.op == Op::IfElse || expr.op == Op::Coalesce) && MakesSeries(expr))
    return ChooseSeriesLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::MapPack) return MakeMaps(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListApply) return ApplyToLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListConcat) return JoinLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListOrder) return OrderLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListFlatten) return FlattenLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListMeet) return MeetLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListVector) return ComputeListVector(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListZip) return ZipLists(scratch, slot, expr, batch, begin, count, selection);
  // A map is stored as the list of its entries.
  if (expr.op == Op::MapEntries) return Evaluate(scratch, *expr.left, batch, begin, count, selection);
  if (expr.op == Op::ListReduce) return ReduceLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::FormatNested) return FormatNested(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op == Op::ListPosition || expr.op == Op::ListAny) return SearchLists(scratch, slot, expr, batch, begin, count, selection);
  if (expr.op >= Op::StructPack || expr.type.is_nested() ||
      ComparesNested(expr))
    return EvaluateNested(scratch, slot, expr, batch, begin, count, selection);
  if (Vector chosen; EvaluateArms(scratch, slot, expr, batch, begin, count, selection, narrow_decimals, chosen)) return chosen;
  const bool connects = expr.op == Op::And || expr.op == Op::Or;
  const bool reversed = connects && SecondGoesFirst(scratch, expr, begin, count, selection, narrow_decimals);
  Vector left;
  if (expr.op != Op::IfElse || !EvaluateCondition(scratch, *expr.left, batch, begin, count, selection, left))
    left = Evaluate(scratch, reversed ? *expr.right : *expr.left, batch, begin, count, selection, narrow_decimals);
  if (expr.op == Op::Cast && KeepsLanes(expr)) return left;
  if (expr.op == Op::Cast && expr.left->type.has_byte_offsets() && expr.type.has_byte_offsets()) {
    if (expr.type.offset_width() == 8) return left;
    // A conditional can discard an oversized value. Carry the failure on its
    // lane until the parent selects a value or materializes the output.
    auto result = left;
    const bool try_cast = (expr.value & kCastTries) != 0;
    auto& out = scratch.slots[slot];
    auto& errors = out.errors;
    errors.assign((count + 7) / 8, 0);
    bool nulled = false;
    for (size_t i = 0; i < (selection ? selection->size() : count); ++i) {
      const auto row = selection ? (*selection)[i] : i;
      if (HasError(left, row)) {
        bits::SetBitTo(errors.data(), row, true);
        result.errors = errors.data();
      } else if (IsValid(left, row) && ReadString(left, row)->size() > INT32_MAX) {
        if (try_cast) {
          nulled = true;
        } else {
          bits::SetBitTo(errors.data(), row, true);
          result.errors = errors.data();
        }
      }
    }
    if (nulled) {
      out.strings.assign(count, std::string_view{});
      out.validity.assign((count + 7) / 8, 0);
      for (size_t i = 0; i < (selection ? selection->size() : count); ++i) {
        const auto row = selection ? (*selection)[i] : i;
        const bool child_err = HasError(left, row);
        const bool ok = IsValid(left, row) && !child_err && ReadString(left, row)->size() <= INT32_MAX;
        if (ok) out.strings[row] = *ReadString(left, row);
        bits::SetBitTo(out.validity.data(), row, ok || child_err);
      }
      result.string_column = nullptr;
      result.strings = out.strings.data();
      result.validity = out.validity.data();
      result.offset = 0;
    }
    return result;
  }
  // The first operand can decide which rows need the others.
  const auto next = [&](const BoundExpr& operand, bool otherwise) {
    const bool decides = connects || expr.op == Op::IfElse || expr.op == Op::Coalesce;
    const auto rows = decides ? RowsThatNeed(scratch, expr.op, operand, otherwise, left, begin, count, selection, narrow_decimals) : selection;
    const KeptResults::Some some(scratch, selection, rows);
    return Evaluate(scratch, operand, batch, begin, count, rows, narrow_decimals);
  };
  const auto right = expr.right ? next(reversed ? *expr.left : *expr.right, false) : Vector{};
  if (expr.op >= Op::IfElse) {
    const auto other = expr.otherwise ? next(*expr.otherwise, true) : Vector{};
    // Substrings, trims and conditional arms can borrow a descendant's bytes.
    if (!expr.type.has_byte_offsets() || OwnsStringBytes(expr.op)) scratch.next = slot + 1;
    return EvaluateExprOp(expr, left, right, other, count, selection, scratch.slots[slot], scratch.query);
  }
  // Recursion may move descriptors, but never the payloads in their PMR vectors.
  auto& output = scratch.slots[slot];
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  if (narrow_decimals && decimal && TryDecimal64(expr, left, right, count, output)) {
    scratch.next = slot + 1;
    return {Vector::Decimal64, reinterpret_cast<const std::byte*>(output.values.data()),
            left.validity || right.validity ? output.validity.data() : nullptr};
  }
  if (decimal) output.decimals.resize(count); else output.values.resize(count);
  const bool checked = decimal && (expr.op == Op::Add || expr.op == Op::Subtract || expr.op == Op::Multiply);
  ArithmeticErrors errors;
  if (ExtendedOp(expr) || checked || expr.can_overflow || left.errors || right.errors) {
    output.errors.assign((count + 7) / 8, 0);
    errors.rows = output.errors.data();
  }
  const bool null_test = expr.op == Op::IsNull || expr.op == Op::IsNotNull;
  uint8_t* validity = nullptr;
  if (!null_test && (left.validity || right.validity || (expr.op == Op::Cast && (expr.value & kCastTries)))) {
    output.validity.resize((count + 7) / 8);
    validity = output.validity.data();
  }
  if (ExtendedOp(expr)) {
    EvaluateExtended(expr, left, right, count, selection, output, validity, errors.rows, errors.failed);
  } else if (null_test) {
    for (uint64_t row = 0; row < count; ++row)
      output.values[row] = IsValid(left, row) == (expr.op == Op::IsNotNull);
  } else if (expr.op == Op::Not) {
    VisitValues(left, [&](auto get) {
      for (uint64_t row = 0; row < count; ++row) output.values[row] = !get(row);
    });
    if (validity)
      for (uint64_t row = 0; row < count; ++row) bits::SetBitTo(validity, row, IsValid(left, row));
  } else if (expr.op == Op::And || expr.op == Op::Or) {
    const bool conjunction = expr.op == Op::And;
    VisitValues(left, [&](auto lhs) {
      VisitValues(right, [&](auto rhs) {
        for (uint64_t row = 0; row < count; ++row) {
          const bool a = lhs(row), b = rhs(row);
          output.values[row] = conjunction ? a && b : a || b;
          if (validity) {
            const bool av = IsValid(left, row), bv = IsValid(right, row);
            bits::SetBitTo(validity, row, (av && bv) ||
                (av && a != conjunction) || (bv && b != conjunction));
          }
        }
      });
    });
  } else {
    if (expr.left->type.id() == TypeId::Decimal128) {
      const auto rows = selection ? selection->size() : count;
      VisitDecimalBinary(expr, left, right, errors, [&](auto get) {
        VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
          VisitBinaryValidity(left, right, [&](auto valid) {
            auto write = [&](auto& values) {
              for (uint64_t i = 0; i < rows; ++i) {
                const auto row = index(i);
                values[row] = valid(row) ? get(row) : 0;
              }
            };
            if (decimal) write(output.decimals);
            else write(output.values);
          });
        });
      });
    } else {
      if (expr.can_overflow) errors.failed |= FindOverflow(expr, left, right, count, selection, errors.rows).has_value();
      VisitIntegerBinary(expr, left, right, [&](auto get) {
        for (uint64_t row = 0; row < count; ++row) output.values[row] = get(row);
      });
    }
    if (validity) {
      VisitBinaryValidity(left, right, [&](auto valid) {
        for (uint64_t row = 0; row < count; ++row) bits::SetBitTo(validity, row, valid(row));
      });
    }
  }
  bool failed = errors.failed;
  if (left.errors || right.errors) {
    const bool eager = null_test || connects;
    // An error in one operand of AND or OR does not count if the other operand decides alone.
    const bool conjunction = expr.op == Op::And;
    const auto decides = [&](const Vector& other, uint64_t row) {
      return connects && !HasError(other, row) && IsValid(other, row) && (ReadLane(other, row) != 0) != conjunction;
    };
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      const auto rows = selection ? selection->size() : count;
      for (uint64_t i = 0; i < rows; ++i) {
        const auto row = index(i);
        if ((eager || !validity || bits::GetBit(validity, row)) &&
            ((HasError(left, row) && !decides(right, row)) || (HasError(right, row) && !decides(left, row)))) {
          bits::SetBitTo(output.errors.data(), row, true);
          // Poison is never null: an arbitrary failed value must not hide its
          // own error through three-valued logic in a parent expression.
          if (validity) bits::SetBitTo(validity, row, true);
          failed = true;
        }
      }
    });
  }
  scratch.next = slot + 1;
  Vector result{decimal ? Vector::Decimal128 : expr.type == Type::UInt64 ? Vector::UInt64 : Vector::Integers,
      decimal ? reinterpret_cast<const std::byte*>(output.decimals.data()) : reinterpret_cast<const std::byte*>(output.values.data()), validity};
  if (failed) result.errors = output.errors.data();
  return result;
}
}  // namespace
}  // namespace quixote::detail
