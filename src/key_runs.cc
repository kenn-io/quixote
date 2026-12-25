// SPDX-License-Identifier: MIT
#include "key_runs.h"
#include "grouping.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "string_ops_view.h"

namespace quixote::detail {
namespace {
// Computes an integer key as the grouping does, which often needs no memory for the values. Not inlined, because so much
// code beside the other loops changes how these are compiled.
[[gnu::noinline]] void MarkComputedChanges(KernelScratch& scratch, const BoundExpr& key, std::span<const Column> input,
                                           uint64_t begin, uint64_t count, Selection selection, std::span<uint8_t> changed) {
  VisitExpression(scratch, key, input, begin, count, selection, [&](auto get, auto valid) {
    int64_t previous = 0;
    bool present = false;
    for (size_t r = 0; r < changed.size(); ++r) {
      const uint64_t row = selection ? (*selection)[r] : r;
      const bool here = valid(row);
      const int64_t value = here ? get(row) : 0;
      changed[r] |= value != previous || here != present;
      previous = value;
      present = here;
    }
  });
}
}  // namespace

void MarkKeyChanges(KernelScratch& scratch, std::span<const std::shared_ptr<const BoundExpr>> keys, std::span<const Column> input,
                    uint64_t begin, uint64_t count, Selection selection, std::span<uint8_t> changed) {
  const auto row_at = [&](size_t r) { return selection ? size_t((*selection)[r]) : r; };
  std::ranges::fill(changed, uint8_t{0});
  for (const auto& key : keys) {
    const auto type = key->type;
    if (key->op == Op::Column && type.has_byte_offsets()) {
      const auto& column = input[key->column];
      if (Dictionary(column)) {
        const auto* numbers = column.values.data() + (column.offset + begin) * sizeof(uint32_t);
        const auto read = [&](size_t r) { uint32_t n; std::memcpy(&n, numbers + row_at(r) * sizeof(n), sizeof(n)); return n; };
        uint32_t previous = read(0);
        for (size_t r = 1; r < changed.size(); ++r) {
          const auto number = read(r);
          changed[r] |= number != previous;
          previous = number;
        }
        if (const auto* bits = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr)
          for (size_t r = 1; r < changed.size(); ++r)
            changed[r] |= bits::GetBit(bits, column.offset + begin + row_at(r)) != bits::GetBit(bits, column.offset + begin + row_at(r - 1));
        continue;
      }
      const StringColumnView texts(column);
      auto previous = texts.Get(begin + row_at(0));
      for (size_t r = 1; r < changed.size(); ++r) {
        const auto text = texts.Get(begin + row_at(r));
        changed[r] |= text != previous;
        previous = text;
      }
      continue;
    }
    if (key->op != Op::Column && !InternedGroupKey(type) && !type.is_floating() && type.id() != TypeId::Decimal128) {
      MarkComputedChanges(scratch, *key, input, begin, count, selection, changed);
      continue;
    }
    scratch.next = 0;
    const auto v = key->op == Op::Column ? ColumnVector(type, input[key->column], begin)
                                         : Evaluate(scratch, *key, input, begin, count, selection);
    if (const auto row = FirstError(v, {}, count, selection, false)) ThrowFailure(scratch, *key, input, begin, count, *row);
    if (type.has_byte_offsets()) {
      auto previous = ReadString(v, row_at(0));
      for (size_t r = 1; r < changed.size(); ++r) {
        const auto text = ReadString(v, row_at(r));
        changed[r] |= text != previous;
        previous = text;
      }
    } else if (type == Type::Boolean || type.id() == TypeId::Decimal128) {
      for (size_t r = 1; r < changed.size(); ++r) changed[r] |= ReadLane(v, row_at(r)) != ReadLane(v, row_at(r - 1));
    } else {
      LaneBlock lanes;
      int64_t previous = 0;
      for (size_t first = 0; first < changed.size(); first += kLaneBlock) {
        const LaneRows block{first, std::min<uint64_t>(kLaneBlock, changed.size() - first), selection ? selection->data() + first : nullptr};
        LoadLanes(v, block, lanes);
        if (first) changed[first] |= lanes[0] != previous;
        for (size_t i = 1; i < block.count; ++i) changed[first + i] |= lanes[i] != lanes[i - 1];
        previous = lanes[block.count - 1];
      }
    }
    if (v.validity)
      for (size_t r = 1; r < changed.size(); ++r) changed[r] |= IsValid(v, row_at(r)) != IsValid(v, row_at(r - 1));
  }
  changed[0] = 1;
}
}  // namespace quixote::detail
