// SPDX-License-Identifier: MIT
#include "list_column.h"

#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"
#include "utf8.h"

#include <cstring>

namespace quixote::detail {
namespace {
template <class Offset>
void AddEnd(Offset* ends, uint64_t row, uint64_t size) {
  if (size > static_cast<uint64_t>(std::numeric_limits<Offset>::max() - ends[row]))
    throw EngineError(ErrorCode::ResourceLimit, sizeof(Offset) == 4 ? "list exceeds 32-bit offsets" : "list exceeds 64-bit offsets");
  ends[row + 1] = ends[row] + static_cast<Offset>(size);
}

// A column of `count` fixed-size elements. `visit(copy)` calls copy(from, each) for every vector `from` that has some of
// them, where each(fn) calls fn(to, at) for those.
template <class Visit>
Column PackValues(const std::shared_ptr<QueryBudget>& budget, const Type& type, uint64_t count, bool nullable, const Visit& visit) {
  Column result;
  const uint64_t bitmap = count / 8 + (count % 8 != 0);
  const auto width = ValueBitWidth(type) / 8;
  const auto zeros = [&] {
    auto bits = MutableBuffer::Allocate(budget, bitmap);
    if (bitmap) std::memset(bits.data(), 0, bitmap);
    return bits;
  };
  const auto set = [](uint8_t* bits, uint64_t to, bool value) { bits[to / 8] |= static_cast<uint8_t>(value << (to % 8)); };
  if (nullable) {
    auto valid = zeros();
    auto* bits = reinterpret_cast<uint8_t*>(valid.data());
    bool nulls = false;
    visit([&](const Vector& from, const auto& each) {
      each([&](uint64_t to, uint64_t at) {
        const bool value = IsValid(from, at);
        nulls |= !value;
        set(bits, to, value);
      });
    });
    if (nulls) result.validity = std::move(valid).Freeze();
  }
  auto values = width ? MutableBuffer::Allocate(budget, CheckedSize(count, width)) : zeros();
  visit([&](const Vector& from, const auto& each) {
    VisitTypedValues(type, from, [&](const auto& read) {
      const auto store = [&]<class Word>(Word) {
        each([&, out = values.data()](uint64_t to, uint64_t at) {
          const auto word = static_cast<Word>(read(at));
          std::memcpy(out + to * sizeof(word), &word, sizeof(word));
        });
      };
      switch (width) {
        case 0: each([&, bits = reinterpret_cast<uint8_t*>(values.data())](uint64_t to, uint64_t at) { set(bits, to, read(at) != 0); }); break;
        case 1: store(uint8_t{}); break;
        case 2: store(uint16_t{}); break;
        case 4: store(uint32_t{}); break;
        case 8: store(uint64_t{}); break;
        case 16: store(Int128{}); break;
        default: throw EngineError(ErrorCode::Internal, "unsupported width of an element");
      }
    });
  });
  result.values = std::move(values).Freeze();
  return result;
}

StringValue TextAt(const Vector& from, uint64_t at, StopCheck& stop) {
  const auto value = IsValid(from, at) ? ReadString(from, at) : std::nullopt;
  stop.Add(value ? value->size() : 0);
  return value;
}

// Elements that follow each other in one vector.
struct Run {
  uint64_t begin, count;
};
Column PackRuns(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& from, std::span<const Run> runs,
                uint64_t count, StopCheck& stop) {
  if (type.has_byte_offsets()) {
    // The places come in order, twice.
    const Run* run = runs.data();
    uint64_t first = 0;
    return MakeStrings(budget, count, type.offset_width(), [&](size_t i) {
      if (!i) run = runs.data(), first = 0;
      while (i - first >= run->count) first += run++->count;
      return TextAt(from, run->begin + (i - first), stop);
    });
  }
  return PackValues(budget, type, count, from.validity, [&](const auto& copy) {
    copy(from, [&](const auto& fn) {
      uint64_t to = 0;
      for (const auto& run : runs) {
        stop.Add(run.count * sizeof(int64_t));
        for (uint64_t i = 0; i < run.count; ++i) fn(to + i, run.begin + i);
        to += run.count;
      }
    });
  });
}

// The elements of `rows` lists that each have one in every vector.
template <class RowAt>
Column PackAcross(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<const Vector> from, uint64_t rows,
                  const RowAt& row_at, StopCheck& stop) {
  const auto width = from.size();
  if (type.has_byte_offsets()) {
    uint64_t row = 0, column = 0;
    return MakeStrings(budget, rows * width, type.offset_width(), [&](size_t i) {
      if (!i) row = column = 0;
      const auto value = TextAt(from[column], row_at(row), stop);
      if (++column == width) column = 0, ++row;
      return value;
    });
  }
  const bool nullable = std::ranges::any_of(from, [](const Vector& vector) { return vector.validity != nullptr; });
  return PackValues(budget, type, rows * width, nullable, [&](const auto& copy) {
    for (size_t column = 0; column < width; ++column) {
      stop.Add(rows * sizeof(int64_t));
      copy(from[column], [&](const auto& fn) { for (uint64_t i = 0; i < rows; ++i) fn(i * width + column, row_at(i)); });
    }
  });
}
}  // namespace

std::optional<Column> PackLists(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& lists,
                                uint64_t count, Selection selection, const QueryState* query) {
  if (!type.is_list() || !lists.nested_rows || type.value_field().type.is_nested()) return {};
  const auto rows = selection ? selection->size() : count;
  const auto row_at = [&](uint64_t i) -> uint64_t { return selection ? (*selection)[i] : i; };
  const NestedRow* one = nullptr;
  bool nulls = false;
  for (uint64_t i = 0; i < rows; ++i) {
    if (!IsValid(lists, row_at(i))) {
      nulls = true;
      continue;
    }
    const auto& list = lists.nested_rows[row_at(i)];
    if (!list.packed_fields || list.map_projection || !list.encoded.empty()) return {};
    if (one && (one->packed_fields != list.packed_fields || one->across != list.across || (one->across && one->size != list.size))) return {};
    one = &list;
  }
  if (!one || (one->across && nulls)) return {};

  Column result;
  result.offset_width = type.offset_width();
  if (nulls) {
    auto valid = MutableBuffer::Allocate(budget, (rows + 7) / 8);
    auto* bits = reinterpret_cast<uint8_t*>(valid.data());
    std::memset(bits, 0, valid.size());
    for (uint64_t i = 0; i < rows; ++i) bits[i / 8] |= static_cast<uint8_t>(IsValid(lists, row_at(i)) << (i % 8));
    result.validity = std::move(valid).Freeze();
  }
  BudgetResource resource(budget);
  std::pmr::vector<Run> runs(&resource);
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, result.offset_width));
  const auto fill = [&]<class Offset>(Offset) {
    auto* ends = reinterpret_cast<Offset*>(offsets.data());
    ends[0] = 0;
    for (uint64_t i = 0; i < rows; ++i) {
      if (!IsValid(lists, row_at(i))) {
        AddEnd(ends, i, 0);
        continue;
      }
      const auto& list = lists.nested_rows[row_at(i)];
      AddEnd(ends, i, list.size);
      if (!list.size || list.across) continue;
      if (!runs.empty() && runs.back().begin + runs.back().count == list.row) runs.back().count += list.size;
      else runs.push_back({list.row, list.size});
    }
    return static_cast<uint64_t>(ends[rows]);
  };
  const auto total = result.offset_width == 4 ? fill(int32_t{}) : fill(int64_t{});
  result.offsets = std::move(offsets).Freeze();
  StopCheck stop(query, "copy of lists cancelled");
  result.children = NestedColumns::Make(budget, type, total, [&](size_t) {
    const auto& item = type.value_field();
    return StoredField(item, one->across ? PackAcross(budget, item.type, {one->packed_fields, one->size}, rows, row_at, stop)
                                         : PackRuns(budget, item.type, *one->packed_fields, runs, total, stop));
  });
  return result;
}
}  // namespace quixote::detail
