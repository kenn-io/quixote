// SPDX-License-Identifier: MIT
// Copies rows of nested columns level by level. The rows to copy are runs of neighbours. A run of lists is
// one run of elements again, unless a null list in it has elements in storage, so there are never more runs
// than rows, and the values of a level move in blocks.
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
  // Call it before copying this many bytes.
  void Add(uint64_t bytes) {
    if (bytes_ < kEvery) bytes_ += bytes;
    else Check(bytes);
  }

 private:
  void Check(uint64_t bytes) {
    if (query_ && query_->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "copy of nested values cancelled");
    bytes_ = bytes;
  }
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

bool HasNulls(const ColumnRun& run) {
  if (!run.column) return true;
  const auto* valid = Bits(run.column->validity);
  if (!valid) return false;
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

Buffer CopyValidity(const std::shared_ptr<QueryBudget>& budget, std::span<const ColumnRun> runs, uint64_t count) {
  if (std::ranges::none_of(runs, HasNulls)) return {};
  const auto bytes = (count + 7) / 8;
  auto out = MutableBuffer::Allocate(budget, bytes);
  auto* to = reinterpret_cast<uint8_t*>(out.data());
  std::memset(to, 0, bytes);
  uint64_t row = 0;
  for (const auto& run : runs) {
    if (run.column) CopyBits(Bits(run.column->validity), run.begin, to, row, run.count);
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
                 uint64_t count, const QueryState* query) {
  const auto width = ValueBitWidth(type) / 8;
  auto out = MutableBuffer::Allocate(budget, width ? CheckedSize(count, width) : (count + 7) / 8);
  if (!count) return std::move(out).Freeze();
  const StopCheck stop(query);
  switch (width) {
    case 0: {
      auto* to = reinterpret_cast<uint8_t*>(out.data());
      std::memset(to, 0, out.size());
      uint64_t row = 0;
      for (const auto& run : runs) {
        if (run.column) CopyBits(Bits(run.column->values), run.begin, to, row, run.count);
        row += run.count;
      }
      break;
    }
    case 1: CopyValues<1>(runs, out.data(), stop); break;
    case 2: CopyValues<2>(runs, out.data(), stop); break;
    case 4: CopyValues<4>(runs, out.data(), stop); break;
    case 8: CopyValues<8>(runs, out.data(), stop); break;
    case 16: CopyValues<16>(runs, out.data(), stop); break;
    default: throw EngineError(ErrorCode::Internal, "unsupported gather width");
  }
  return std::move(out).Freeze();
}

// Writes the offsets of the rows, adds what they hold, bytes or elements, to `parts` and returns how many
// that are. A null holds nothing, even if the source has something there.
template <class Offset>
uint64_t CopyOffsets(std::span<const ColumnRun> runs, Offset* to, bool elements, std::pmr::vector<ColumnRun>& parts) {
  to[0] = 0;
  for (const auto& run : runs) {
    if (!run.column) {
      std::fill_n(to + 1, run.count, to[0]);
      to += run.count;
      continue;
    }
    const auto* valid = Bits(run.column->validity);
    const auto* values = elements ? &run.column->children->columns.front() : run.column;
    const auto origin = elements ? values->offset : 0;
    for (auto row = run.begin, end = run.begin + run.count; row < end;) {
      if (valid && !bits::GetBit(valid, row)) {
        to[1] = to[0];
        ++to, ++row;
        continue;
      }
      auto stop = valid ? row + 1 : end;
      while (stop < end && bits::GetBit(valid, stop)) ++stop;
      const auto* from = run.column->offsets.data();
      const auto first = LoadOffset<Offset>(from, row), last = LoadOffset<Offset>(from, stop);
      if (last - first > std::numeric_limits<Offset>::max() - to[0])
        throw EngineError(ErrorCode::ResourceLimit, std::string(elements ? "list" : "byte data") + " exceeds " +
                                                        (sizeof(Offset) == 4 ? "32" : "64") + "-bit offsets");
      if (last > first)
        parts.push_back({values, origin + static_cast<uint64_t>(first), static_cast<uint64_t>(last - first)});
      const auto move = static_cast<Offset>(to[0] - first);
      while (row < stop) *++to = static_cast<Offset>(LoadOffset<Offset>(from, ++row) + move);
    }
  }
  return static_cast<uint64_t>(to[0]);
}
}  // namespace

Column CopyRuns(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<const ColumnRun> runs,
                uint64_t count, const QueryState* query) {
  Column out;
  out.validity = CopyValidity(budget, runs, count);
  if (!type.is_nested() && !type.has_byte_offsets()) {
    out.values = CopyFixed(budget, type, runs, count, query);
    return out;
  }
  BudgetResource resource(budget);
  std::pmr::vector<ColumnRun> inner(&resource);
  if (type.id() == TypeId::kStruct) {
    out.offset_width = type.offset_width();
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
      ? CopyOffsets(runs, reinterpret_cast<int64_t*>(offsets.data()), elements, inner)
      : CopyOffsets(runs, reinterpret_cast<int32_t*>(offsets.data()), elements, inner);
  if (elements) {
    out.children = NestedColumns::Make(budget, type, size, [&](size_t) {
      return CopyRuns(budget, type.fields().front().type, inner, size, query);
    });
  } else {
    auto values = MutableBuffer::Allocate(budget, size);
    auto* to = values.data();
    StopCheck stop(query);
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
