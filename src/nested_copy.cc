// SPDX-License-Identifier: MIT
// Copies rows of nested columns level by level. The rows to copy are runs of neighbours. A run of lists is
// one run of elements again, unless a null list in it has elements in storage, so there are never more runs
// than rows, and the values of a level move in blocks. A null holds nothing: what its fields, elements or
// bytes have in storage is not copied.
#include "nested_copy.h"

#include <algorithm>
#include <limits>
#include <string>

#include "quixote/error.h"
#include "runtime.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"

namespace quixote::detail {
namespace {
class StopCheck {
 public:
  explicit StopCheck(const QueryState* query) : query_(query) {}
  // Call it before copying the bytes of a run.
  void Add(uint64_t bytes) {
    if (bytes < kEvery - bytes_) {
      bytes_ += bytes;
      return;
    }
    if (query_ && query_->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "copy of nested values cancelled");
    bytes_ = std::min(bytes, kEvery);
  }

 private:
  static constexpr uint64_t kEvery = 8 << 20;
  const QueryState* query_;
  uint64_t bytes_ = kEvery;  // The first call checks.
};

const uint8_t* Bits(const Buffer& buffer) {
  return buffer.size() ? reinterpret_cast<const uint8_t*>(buffer.data()) : nullptr;
}

// Sets the bits of `to`, which are zero, to those of `from`, or to one without `from`.
void CopyBits(const uint8_t* from, uint64_t from_bit, uint8_t* to, uint64_t to_bit, uint64_t count) {
  const auto one = [&] {
    to[to_bit / 8] |= static_cast<uint8_t>((!from || bits::GetBit(from, from_bit)) << (to_bit % 8));
    ++from_bit, ++to_bit, --count;
  };
  while (count && to_bit % 8) one();
  auto* out = to + to_bit / 8;
  const auto bytes = count / 8;
  if (!from) {
    std::memset(out, 0xff, bytes);
  } else if (const auto shift = from_bit % 8; !shift) {
    if (bytes) std::memcpy(out, from + from_bit / 8, bytes);
  } else {
    // The last bit of each byte lies in the next one, so that one can be read.
    const auto* in = from + from_bit / 8;
    for (uint64_t i = 0; i < bytes; ++i) out[i] = static_cast<uint8_t>(in[i] >> shift | in[i + 1] << (8 - shift));
  }
  from_bit += bytes * 8;
  to_bit += bytes * 8;
  count -= bytes * 8;
  while (count) one();
}

bool HasNulls(const ColumnRun& run, StopCheck& stop) {
  if (!run.column) return true;
  const auto* valid = Bits(run.column->validity);
  if (!valid) return false;
  stop.Add((run.count + 7) / 8);
  auto at = run.begin;
  const auto end = run.begin + run.count;
  for (; at < end && at % 8; ++at)
    if (!bits::GetBit(valid, at)) return true;
  for (; at + 8 <= end; at += 8)
    if (valid[at / 8] != 0xff) return true;
  for (; at < end; ++at)
    if (!bits::GetBit(valid, at)) return true;
  return false;
}

// A bit of `buffer` for each row, and zero for a run without a column.
Buffer CopyBitmap(const std::shared_ptr<QueryBudget>& budget, std::span<const ColumnRun> runs, uint64_t count,
                  Buffer Column::* buffer, StopCheck stop) {
  auto out = MutableBuffer::Allocate(budget, (count + 7) / 8);
  if (!count) return std::move(out).Freeze();
  auto* to = reinterpret_cast<uint8_t*>(out.data());
  for (size_t at = 0, block; at < out.size(); at += block) {
    block = std::min<size_t>(out.size() - at, 8 << 20);
    stop.Add(block);
    std::memset(to + at, 0, block);
  }
  uint64_t row = 0;
  for (const auto& run : runs) {
    stop.Add((run.count + 7) / 8);
    if (run.column) CopyBits(Bits(run.column->*buffer), run.begin, to, row, run.count);
    row += run.count;
  }
  return std::move(out).Freeze();
}

template <size_t Width>
void CopyValues(std::span<const ColumnRun> runs, std::byte* to, StopCheck stop) {
  for (const auto& run : runs) {
    stop.Add(run.count * Width);
    if (!run.column) {
      std::memset(to, 0, run.count * Width);
    } else {
      const auto* from = run.column->values.data() + run.begin * Width;
      if (run.count > 4) std::memcpy(to, from, run.count * Width);
      else for (uint64_t i = 0; i < run.count; ++i) std::memcpy(to + i * Width, from + i * Width, Width);
    }
    to += run.count * Width;
  }
}

Buffer CopyFixed(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<const ColumnRun> runs,
                 uint64_t count, StopCheck stop) {
  const auto width = ValueBitWidth(type) / 8;
  if (!width) return CopyBitmap(budget, runs, count, &Column::values, stop);
  auto out = MutableBuffer::Allocate(budget, CheckedSize(count, width));
  if (!count) return std::move(out).Freeze();
  switch (width) {
    case 1: CopyValues<1>(runs, out.data(), stop); break;
    case 2: CopyValues<2>(runs, out.data(), stop); break;
    case 4: CopyValues<4>(runs, out.data(), stop); break;
    case 8: CopyValues<8>(runs, out.data(), stop); break;
    case 16: CopyValues<16>(runs, out.data(), stop); break;
    default: throw EngineError(ErrorCode::Internal, "unsupported gather width");
  }
  return std::move(out).Freeze();
}

// Makes each null of a column a run without one.
void SplitAtNulls(std::span<const ColumnRun> runs, std::pmr::vector<ColumnRun>& out, StopCheck stop) {
  for (const auto& run : runs) {
    stop.Add((run.count + 7) / 8);
    const auto* valid = run.column ? Bits(run.column->validity) : nullptr;
    if (!valid) {
      AddRun(out, run);
      continue;
    }
    for (auto row = run.begin, end = run.begin + run.count; row < end;) {
      const auto first = row;
      const bool holds = bits::GetBit(valid, row);
      while (++row < end && bits::GetBit(valid, row) == holds) {}
      AddRun(out, {holds ? run.column : nullptr, holds ? first : 0, row - first});
    }
  }
}

// Writes the offsets of the rows, adds what they hold, bytes or elements, to `parts` and returns how many
// that are.
template <class Offset>
uint64_t CopyOffsets(std::span<const ColumnRun> runs, Offset* to, bool elements, std::pmr::vector<ColumnRun>& parts,
                     StopCheck stop) {
  to[0] = 0;
  for (const auto& run : runs) {
    stop.Add(run.count * sizeof(Offset));
    if (!run.column) {
      std::fill_n(to + 1, run.count, to[0]);
      to += run.count;
      continue;
    }
    const auto* values = elements ? &run.column->children->columns.front() : run.column;
    const auto* from = run.column->offsets.data();
    const auto end = run.begin + run.count;
    const auto first = LoadOffset<Offset>(from, run.begin), last = LoadOffset<Offset>(from, end);
    if (last - first > std::numeric_limits<Offset>::max() - to[0])
      throw EngineError(ErrorCode::ResourceLimit, std::string(elements ? "list" : "byte data") + " exceeds " +
                                                      (sizeof(Offset) == 4 ? "32" : "64") + "-bit offsets");
    if (last > first)
      AddRun(parts, {values, (elements ? values->offset : 0) + static_cast<uint64_t>(first),
                     static_cast<uint64_t>(last - first)});
    const auto move = static_cast<Offset>(to[0] - first);
    for (auto row = run.begin; row < end;) *++to = static_cast<Offset>(LoadOffset<Offset>(from, ++row) + move);
  }
  return static_cast<uint64_t>(to[0]);
}
}  // namespace

Column CopyRuns(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<const ColumnRun> runs,
                uint64_t count, const QueryState* query) {
  Column out;
  StopCheck stop(query);
  const bool nulls = std::ranges::any_of(runs, [&](const ColumnRun& run) { return HasNulls(run, stop); });
  if (nulls) out.validity = CopyBitmap(budget, runs, count, &Column::validity, stop);
  if (!type.is_nested() && !type.has_byte_offsets()) {
    out.values = CopyFixed(budget, type, runs, count, stop);
    return out;
  }
  BudgetResource resource(budget);
  std::pmr::vector<ColumnRun> split(&resource), inner(&resource);
  if (nulls) {
    SplitAtNulls(runs, split, stop);
    runs = split;
  }
  if (type.id() == TypeId::kStruct) {
    out.children = NestedColumns::Make(budget, type, count, [&](size_t field) {
      inner.assign(runs.begin(), runs.end());
      for (auto& run : inner) {
        if (!run.column) continue;
        run.column = &run.column->children->columns[field];
        run.begin += run.column->offset;
      }
      return StoredField(type.fields()[field], CopyRuns(budget, type.fields()[field].type, inner, count, query));
    });
    return out;
  }
  out.offset_width = type.offset_width();
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(count + 1, out.offset_width));
  const bool elements = type.is_nested();
  const auto size = out.offset_width == 8
      ? CopyOffsets(runs, reinterpret_cast<int64_t*>(offsets.data()), elements, inner, stop)
      : CopyOffsets(runs, reinterpret_cast<int32_t*>(offsets.data()), elements, inner, stop);
  if (elements) {
    out.children = NestedColumns::Make(budget, type, size, [&](size_t) {
      return CopyRuns(budget, type.fields().front().type, inner, size, query);
    });
  } else {
    auto values = MutableBuffer::Allocate(budget, size);
    auto* to = values.data();
    for (const auto& part : inner) {
      stop.Add(part.count);
      std::memcpy(to, part.column->values.data() + part.begin, part.count);
      to += part.count;
    }
    out.values = std::move(values).Freeze();
  }
  out.offsets = std::move(offsets).Freeze();
  return out;
}

Column GatherNested(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Column& column,
                    std::span<const uint32_t> rows, const QueryState* query) {
  BudgetResource resource(budget);
  std::pmr::vector<ColumnRun> runs(&resource);
  for (const auto row : rows) AddRow(runs, &column, row);
  return CopyRuns(budget, type, runs, rows.size(), query);
}
}  // namespace quixote::detail
