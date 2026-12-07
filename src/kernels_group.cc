// SPDX-License-Identifier: MIT
#include "kernels_visit.h"
#include "nested.h"
#include "kernels_output.h"
#include "grouping.h"

namespace quixote::detail {
namespace {
// Lookups consume 64-bit lanes. Strings use context-local IDs and floats use
// one representation for zero and one for NaN across every lookup backend.
template <class Fn>
void VisitGroupKey(GroupState& groups, KernelScratch& scratch, const BoundExpr& expr,
                   std::span<const Column> batch, uint64_t begin, uint64_t count,
                   Selection selection, Fn fn) {
  const bool decimal = expr.type.id() == TypeId::Decimal128;
  if (!InternedGroupKey(expr.type) && !expr.type.is_floating() && !decimal) {
    VisitExpression(scratch, expr, batch, begin, count, selection, fn);
    return;
  }
  scratch.next = 0;
  const auto v = Evaluate(scratch, expr, batch, begin, count, selection);
  if (AnyErrors(v, {}, count, selection, false))
    throw EngineError(ErrorCode::Invalid, "group key overflow");
  const bool interned = InternedGroupKey(expr.type);
  fn([&](uint64_t row) -> int64_t {
    if (expr.type.has_byte_offsets()) return groups.strings.Intern(*ReadString(v, row));
    if (decimal) {
      const Int128 value = ReadLane(v, row);
      if (interned) return groups.strings.Intern({reinterpret_cast<const char*>(&value), sizeof(value)});
      // Two values that differ only above 64 bits must not share a group.
      const auto lane = static_cast<int64_t>(value);
      if (lane != value) throw EngineError(ErrorCode::Invalid, "group key overflow");
      return lane;
    }
    const auto lane = ReadLane(v, row);
    return expr.type == Type::Float32 ? FloatKey(Float32Value(lane)) : FloatKey(FloatValue(lane, expr.type));
  }, [&](uint64_t row) { return IsValid(v, row); });
}
}  // namespace

Column MarkDistinctRuns(const std::shared_ptr<QueryBudget>& budget, const Batch& batch,
                        const std::optional<Batch>& previous, std::span<const BoundPlan::OrderKey> keys) {
  const size_t rows = batch.num_rows();
  auto flags = MutableBuffer::Allocate(budget, (rows + 7) / 8);
  std::memset(flags.data(), 0, flags.size());
  auto* starts = reinterpret_cast<uint8_t*>(flags.data());
  if (!previous) bits::SetBitTo(starts, 0, true);
  const auto columns = Columns(batch);
  for (const auto& key : keys) {
    const auto c = key.column;
    const Type type = batch.schema().fields[c].type;
    const auto current = ColumnVector(type, columns[c]);
    const auto prior = previous ? ColumnVector(type, Columns(*previous)[c]) : current;
    for (size_t row = 0; row < rows; ++row) {
      if (bits::GetBit(starts, row)) continue;
      const auto& other = row ? current : prior;
      const auto j = row ? row - 1 : previous->num_rows() - 1;
      const bool a = IsValid(current, row), b = IsValid(other, j);
      bool different = a != b;
      if (a && b) {
        if (type.has_byte_offsets()) different = ReadString(current, row) != ReadString(other, j);
        else if (type.is_floating()) {
          different = FloatCompare(FloatValue(ReadLane(current, row), type), FloatValue(ReadLane(other, j), type)) != 0;
        } else different = ReadLane(current, row) != ReadLane(other, j);
      }
      bits::SetBitTo(starts, row, different);
    }
  }
  const auto arg = keys.back().column;
  const auto value = ColumnVector(batch.schema().fields[arg].type, columns[arg]);
  if (value.validity) {
    for (size_t row = 0; row < rows; ++row)
      if (!IsValid(value, row)) bits::SetBitTo(starts, row, false);
  }
  // COUNT reads the validity bits. The same bits encode a true Boolean for
  // each present value so the intermediate column is a valid Arrow bitmap.
  auto marked = std::move(flags).Freeze();
  return {marked, marked};
}

void AccumulateGroups(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection, GroupState& groups) {
  const auto rows = selection ? selection->size() : count;
  if (!rows) return;
  const auto keys = plan.keys.size(), aggregates = plan.values.size();
  auto& work = groups.scratch;
  work.ids.resize(rows);
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  if (keys == 1) {
    const auto capacity = std::min<uint64_t>(rows, SwissTable::kMiniBatchLength);
    work.keys.resize(capacity);
    work.valid.resize(capacity);
    work.hashes.resize(capacity);
    auto* key_data = work.keys.data();
    auto* validity = work.valid.data();
    auto* hashes = work.hashes.data();
    auto* group_ids = work.ids.data();
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitGroupKey(groups, scratch, *plan.keys[0], input, begin, count, selection, [=, &groups](auto get, auto valid) {
        for (uint64_t first = 0; first < rows; first += capacity) {
          const auto n = std::min(capacity, rows - first);
          for (uint64_t r = 0; r < n; ++r) {
            const auto row = index(first + r);
            const bool present = valid(row);
            const int64_t value = present ? get(row) : 0;
            key_data[r] = value;
            validity[r] = present;
          }
          HashGroupKeys(key_data, n, hashes);
          groups.Map({key_data, n}, {validity, n}, {hashes, n}, {group_ids + first, n});
        }
      });
    });
  } else {
    work.keys.resize(CheckedSize(rows, keys));
    work.valid.resize(work.keys.size());
    work.hashes.resize(rows);
    auto* key_data = work.keys.data();
    auto* validity = work.valid.data();
    auto* hashes = work.hashes.data();
    for (std::size_t c = 0; c < keys; ++c) {
      VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitGroupKey(groups, scratch, *plan.keys[c], input, begin, count, selection, [=](auto get, auto valid) {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            const bool present = valid(row);
            const int64_t value = present ? get(row) : 0;
            key_data[r * keys + c] = value;
            validity[r * keys + c] = present;
            const auto hash = HashNumericGroupKey(value, present);
            hashes[r] = c == 0 ? hash : CombineGroupHashes(hashes[r], hash);
          }
        });
      });
    }
    groups.Map(work.keys, work.valid, work.hashes, work.ids);
  }
#else
  if (keys == 2 && groups.MapBytePairs(input, begin, count, selection)) {
    // The two key bytes identify an exact tuple in the batch cache.
  } else if (groups.MapFixedKeys(input, begin, count, selection)) {
    // Fixed-width column keys were mapped directly from their physical lanes.
  } else if (keys == 1) {
    auto* ids = work.ids.data();
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitGroupKey(groups, scratch, *plan.keys[0], input, begin, count, selection, [&](auto get, auto valid) {
        for (std::size_t r = 0; r < rows; ++r) {
          const auto row = index(r);
          const bool present = valid(row);
          ids[r] = groups.FindOne(present ? get(row) : 0, present);
        }
      });
    });
  } else {
    work.keys.resize(CheckedSize(rows, keys));
    work.valid.resize(work.keys.size());
    work.hashes.assign(rows, 0);
    for (std::size_t c = 0; c < keys; ++c) {
      VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitGroupKey(groups, scratch, *plan.keys[c], input, begin, count, selection, [&](auto get, auto valid) {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            const bool present = valid(row);
            const int64_t value = present ? get(row) : 0;
            work.keys[r * keys + c] = value;
            work.valid[r * keys + c] = present;
            work.hashes[r] = HashGroupKey(work.hashes[r], value, present);
          }
        });
      });
    }
    for (std::size_t r = 0; r < rows; ++r) {
      work.ids[r] = groups.FindOrInsert(std::span(work.keys).subspan(r * keys, keys),
                                      std::span(work.valid).subspan(r * keys, keys), work.hashes[r]);
    }
  }
#endif
  auto* state = groups.accumulators().data();
  const auto* ids = work.ids.data();
  for (std::size_t c = 0; c < aggregates; ++c) {
    const auto& expr = *plan.values[c];
    if (!selection && groups.size() <= GroupState::small_groups &&
        (expr.op == Op::Sum || expr.op == Op::Avg) && expr.left->type.id() == TypeId::Decimal128) {
      if (groups.ReuseDecimalColumn(c)) continue;
      // Evaluate and consume cache-sized blocks. Wide or nullable values keep their exact semantics.
      for (uint64_t first = 0; first < count; first += 512) {
        const auto n = std::min<uint64_t>(512, count - first);
        scratch.next = 0;
        const auto v = Evaluate(scratch, *expr.left, input, begin + first, n, {}, true);
        if (AnyErrors(v, {}, n, {}, false)) throw EngineError(ErrorCode::Invalid, "decimal arithmetic overflow");
        groups.AddDecimals(c, v, std::span(ids + first, n));
      }
      continue;
    }
    if (ExtendedAggregate(expr)) {
      scratch.next = 0;
      auto v = Evaluate(scratch,*expr.left,input,begin,count,selection);
      if (AnyErrors(v, {}, count, selection, false)) throw EngineError(ErrorCode::Invalid, "aggregate operand overflow");
      for (size_t r = 0; r < rows; ++r) {
        auto id = ids[r];
        AccumulateExtended(expr,v,selection ? (*selection)[r] : r,state[size_t(id)*aggregates+c],
                           WideAggregate(expr) ? &groups.Decimal(id,c) : nullptr, groups.aggregate_storage);
      }
      continue;
    }
    if (expr.op == Op::CountRows) {
      for (std::size_t r = 0; r < rows; ++r) ++state[std::size_t(ids[r]) * aggregates + c].count;
      continue;
    }
    VisitRows(selection.has_value(), selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitExpression(scratch, *expr.left, input, begin, count, selection, [&](auto get, auto valid) {
        if (expr.op == Op::Count) {
          for (std::size_t r = 0; r < rows; ++r)
            state[std::size_t(ids[r]) * aggregates + c].count += valid(index(r));
        } else if (expr.type.id() == TypeId::Decimal128) {
          bool failed = false;
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            if (valid(row)) {
              auto& target = state[std::size_t(ids[r]) * aggregates + c];
              failed |= ++target.count == 0;
              groups.Decimal(ids[r], c).Add(get(row));
            }
          }
          if (failed) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
        } else {
          for (std::size_t r = 0; r < rows; ++r) {
            const auto row = index(r);
            auto& target = state[std::size_t(ids[r]) * aggregates + c];
            const bool present = valid(row);
            target.count += present;
            target.sum += present ? static_cast<uint64_t>(get(row)) : 0;
          }
        }
      });
    });
  }
}

Batch ReduceGroups(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
    const BoundPlan& plan, const GroupState& groups, std::size_t begin, std::size_t count) {
  std::pmr::vector<Column> columns(resource);
  columns.reserve(plan.schema.fields.size());
  for (std::size_t c = 0; c < plan.keys.size(); ++c) {
    if (plan.keys[c]->type.has_byte_offsets()) {
      columns.push_back(MakeStrings(budget, count, plan.keys[c]->type.offset_width(), [&](size_t r) -> StringValue {
        if (!groups.Valid(begin+r)[c]) return {};
        return groups.strings.Get(groups.Key(begin+r)[c]);
      }));
      continue;
    }
    OutputColumn output(budget, plan.schema.fields[c], count);
    if (plan.keys[c]->type.id() == TypeId::Decimal128) {
      const bool interned = InternedGroupKey(plan.keys[c]->type);
      Write(output, plan.keys[c]->type, count, [](auto r) { return r; },
          [&](auto r) {
            const auto key = groups.Key(begin + r)[c];
            if (!interned) return Int128{key};
            Int128 value;
            const auto bytes = groups.strings.Get(key);
            std::memcpy(&value, bytes.data(), sizeof(value));
            return value;
          }, [&](auto r) { return groups.Valid(begin + r)[c] != 0; });
    } else {
      Write(output, plan.schema.fields[c].type, count, [](auto r) { return r; },
          [&](auto r) { return groups.Key(begin + r)[c]; },
          [&](auto r) { return groups.Valid(begin + r)[c] != 0; });
    }
    columns.push_back(output.Finish());
  }
  const auto aggregates = plan.values.size();
  for (std::size_t c = 0; c < aggregates; ++c) {
    const auto& field = plan.schema.fields[plan.keys.size() + c];
    const bool sum = plan.values[c]->op == Op::Sum;
    const auto* state = groups.accumulators().data() + begin * aggregates + c;
    const auto& expr = *plan.values[c];
    if (field.type.is_nested()) {
      columns.push_back(PackCells(budget, field.type, count, [&](size_t r) {
        const auto& a = state[r*aggregates];
        return a.count ? DecodeCell(field.type, groups.aggregate_storage.strings[a.sum]) : CellValue{};
      }));
      continue;
    }
    if (field.type.has_byte_offsets()) {
      columns.push_back(MakeStrings(budget, count, field.type.offset_width(), [&](size_t r) -> StringValue {
        auto& a = state[r*aggregates];
        return a.count ? StringValue(groups.aggregate_storage.strings[a.sum]) : std::nullopt;
      }));
      continue;
    }
    OutputColumn output(budget, field, count);
    if (ExtendedAggregate(expr)) {
      Write(output,field.type,count,[](auto r){return r;},[&](auto r){
        return FinishExtended(expr,state[r*aggregates],WideAggregate(expr) ? &groups.Decimal(begin+r,c) : nullptr, groups.aggregate_storage.moments);
      },[&](auto r){return AggregateValid(expr.op, state[r*aggregates]);});
    } else if (field.type.id() == TypeId::Decimal128) {
      bool failed = false;
      Write(output, field.type, count, [](auto r) { return r; },
          [&](auto r) {
            Int128 value = 0;
            failed |= !groups.Decimal(begin + r, c).Get(field.type, value);
            return value;
          }, [=](auto r) { return state[r * aggregates].count != 0; });
      if (failed) throw EngineError(ErrorCode::Invalid, "decimal sum overflow");
    } else {
      Write(output, field.type, count, [](auto r) { return r; },
          [=](auto r) { return std::bit_cast<int64_t>(sum ? state[r * aggregates].sum : state[r * aggregates].count); },
          [=](auto r) { return !sum || state[r * aggregates].count != 0; });
    }
    columns.push_back(output.Finish());
  }
  return MakeBatch(budget, plan.schema, count, columns);
}
}  // namespace quixote::detail
