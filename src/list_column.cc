// SPDX-License-Identifier: MIT
#include "list_column.h"

#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"
#include "utf8.h"

#include <algorithm>
#include <cstring>
#include <span>
#include <utility>

namespace quixote::detail {
namespace {
template <class Offset>
[[noreturn]] void ThrowTooLong() {
  throw EngineError(ErrorCode::ResourceLimit, sizeof(Offset) == 4 ? "list exceeds 32-bit offsets" : "list exceeds 64-bit offsets");
}
template <class Offset>
void AddEnd(Offset* ends, uint64_t row, uint64_t size) {
  if (size > static_cast<uint64_t>(std::numeric_limits<Offset>::max() - ends[row])) ThrowTooLong<Offset>();
  ends[row + 1] = ends[row] + static_cast<Offset>(size);
}

// A column of `count` fixed-size elements. `visit(copy)` calls copy(from, each) for every vector `from` that has some of
// them, where each(fn) calls fn(to, at) for those. With `gaps` some elements are in no vector, and are null.
template <class Visit>
Column PackValues(const std::shared_ptr<QueryBudget>& budget, const Type& type, uint64_t count, bool nullable, bool gaps,
                  const Visit& visit) {
  Column result;
  const std::size_t bitmap = CheckedSize(count / 8 + (count % 8 != 0));
  const auto width = ValueBitWidth(type) / 8;
  const auto zeros = [&] {
    auto bits = MutableBuffer::Allocate(budget, bitmap);
    if (bitmap) std::memset(bits.data(), 0, bitmap);
    return bits;
  };
  const auto set = [](uint8_t* bits, uint64_t to, bool value) { bits[to / 8] |= static_cast<uint8_t>(value << (to % 8)); };
  if (nullable || gaps) {
    auto valid = zeros();
    auto* bits = reinterpret_cast<uint8_t*>(valid.data());
    bool nulls = gaps;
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
  if (gaps && width && count) std::memset(values.data(), 0, values.size());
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

// Writes a bitmap bit by bit. It does not own the bitmap, so that a loop can keep all of this in registers.
class BitWriter {
 public:
  explicit BitWriter(MutableBuffer& bitmap) : to_(reinterpret_cast<uint8_t*>(bitmap.data())) {}
  void Add(bool bit) {
    all_ &= bit;
    bits_ |= static_cast<uint32_t>(bit) << filled_;
    if (++filled_ < 8) return;
    *to_++ = static_cast<uint8_t>(bits_);
    bits_ = filled_ = 0;
  }
  // Returns whether all bits are set.
  bool End() {
    if (filled_) *to_ = static_cast<uint8_t>(bits_);
    return all_;
  }

 private:
  uint8_t* to_;
  uint32_t bits_ = 0, filled_ = 0;
  bool all_ = true;
};

// `count` rows of a source from `begin` on, or as many nulls. At most kRunRows, as in a ColumnRun.
struct Piece {
  static constexpr uint32_t kNull = UINT32_MAX;
  uint64_t begin;
  uint32_t source, count;
};
using Pieces = std::pmr::vector<Piece>;

// Adds the rows from `begin` to `end`. This stays out of the loops that find them, and what is rare stays out of this.
[[gnu::noinline]] void AddLong(Pieces& pieces, uint32_t source, uint64_t begin, uint64_t end) {
  for (; end - begin > kRunRows; begin += kRunRows) pieces.push_back({begin, source, kRunRows});
  pieces.push_back({begin, source, static_cast<uint32_t>(end - begin)});
}
void AddPiece(Pieces& pieces, uint32_t source, uint64_t begin, uint64_t end) {
  if (begin == end) return;
  if (end - begin > kRunRows || pieces.size() == pieces.capacity()) return AddLong(pieces, source, begin, end);
  pieces.push_back({begin, source, static_cast<uint32_t>(end - begin)});
}

// Makes one piece of rows that follow each other. The last one stays here until it ends, as a change in the vector for
// each row costs more than all the rest.
class PieceWriter {
 public:
  explicit PieceWriter(Pieces& pieces) : pieces_(pieces) {}
  void Add(uint32_t source, uint64_t begin, uint64_t count) {
    if (source != source_ || begin != end_) {
      AddPiece(pieces_, source_, begin_, end_);
      source_ = source, begin_ = end_ = begin;
    }
    end_ += count;
  }
  void AddNulls(uint64_t count) { Add(Piece::kNull, source_ == Piece::kNull ? end_ : 0, count); }
  void End() {
    AddPiece(pieces_, source_, begin_, end_);
    begin_ = end_;
  }

 private:
  Pieces& pieces_;
  uint32_t source_ = Piece::kNull;
  uint64_t begin_ = 0, end_ = 0;
};

// A vector that has some rows of a new column.
struct Source {
  explicit Source(const Vector& vector)
      : values(vector), column(vector.nested_rows || vector.packed_fields || vector.strings ? nullptr :
                               vector.nested_column ? vector.nested_column : vector.string_column) {}
  Source(const Type& type, const Column& stored, uint64_t begin = 0) : values(ColumnVector(type, stored, begin)), column(&stored) {}
  bool HasOwnNulls() const { return values.validity && !(column && values.validity == reinterpret_cast<const uint8_t*>(column->validity.data())); }

  Vector values;
  const Column* column;  // Where the rows are stored, from values.offset on, or nothing if they were computed.
};
using Sources = std::pmr::vector<Source>;

// The sources that rows of others lead to. These are few: the columns and vectors that one expression reads.
class Found {
 public:
  explicit Found(std::pmr::memory_resource* resource) : sources(resource), keys_(resource) {}
  template <class Make>
  uint32_t Of(const void* key, const Make& make) {
    // Mostly the last one again, or the one after it, as for the elements of [a, b, c].
    if (last_ < keys_.size() && keys_[last_] == key) return last_;
    if (last_ + 1 < keys_.size() && keys_[last_ + 1] == key) return ++last_;
    last_ = static_cast<uint32_t>(std::ranges::find(keys_, key) - keys_.begin());
    if (last_ == keys_.size()) {
      keys_.push_back(key);
      sources.push_back(make());
    }
    return last_;
  }
  Sources sources;

 private:
  std::pmr::vector<const void*> keys_;
  uint32_t last_ = 0;
};

// Puts a column together from pieces of its sources. A list makes pieces of its elements, a struct hands its own on to its
// fields, and only the innermost values are copied. Where all rows of a level are stored, CopyRuns does the rest. The
// functions give nothing for a value in a form that only PackCells knows. Nobody may read a computed row under a null.
class Packer {
 public:
  Packer(const std::shared_ptr<QueryBudget>& budget, const QueryState* query)
      : budget_(budget), query_(query), resource_(budget), stop_(query, "copy of nested values cancelled") {}
  std::pmr::memory_resource* resource() { return &resource_; }

  // Takes the pieces, and gives their memory back once the next level has its own.
  std::optional<Column> Pack(const Type& type, const Sources& sources, Pieces pieces, uint64_t count) {
    CheckStack();
    // Runs of a few values each would only take memory.
    if (type.is_nested() || count / 4 >= pieces.size())
      if (auto copied = Stored(type, sources, pieces, count)) return copied;
    if (type.has_list_offsets()) return Lists(type, sources, pieces, count);
    if (type.is_nested()) return Structs(type, sources, pieces, count);
    return type.has_byte_offsets() ? Texts(type, sources, pieces, count) : Values(type, sources, pieces, count);
  }

 private:
  static void Free(Pieces& pieces) { Pieces(pieces.get_allocator()).swap(pieces); }

  static bool IsKnown(const NestedRow& row) { return row.encoded.empty() && !row.map_projection && (row.packed_fields || row.column); }

  std::optional<Column> Stored(const Type& type, const Sources& sources, Pieces& pieces, uint64_t count) {
    const bool has_offsets = type.has_list_offsets() || type.has_byte_offsets();
    std::pmr::vector<ColumnRun> runs(&resource_);
    for (const auto& piece : pieces) {
      if (piece.source == Piece::kNull) {
        AddRun(runs, {nullptr, 0, piece.count});
        continue;
      }
      const auto& source = sources[piece.source];
      // A cast to offsets of another width can leave the column as it is.
      if (source.column && has_offsets && source.column->offset_width != type.offset_width()) return {};
      if (source.column && !source.HasOwnNulls()) {
        AddRun(runs, {source.column, source.values.offset + piece.begin, piece.count});
        continue;
      }
      if (!source.column && !source.values.nested_rows) return {};
      stop_.Add(piece.count * sizeof(int64_t));
      for (uint64_t row = piece.begin; row < piece.begin + piece.count; ++row) {
        if (!IsValid(source.values, row)) {
          AddRow(runs, nullptr, 0);
        } else if (source.column) {
          AddRun(runs, {source.column, source.values.offset + row, 1});
        } else {
          const auto& value = source.values.nested_rows[row];
          if (!IsKnown(value) || value.packed_fields || value.slice) return {};
          AddRow(runs, value.column, value.row);
        }
      }
    }
    Free(pieces);
    return CopyRuns(budget_, type, runs, count, query_);
  }

  Buffer Validity(const Sources& sources, const Pieces& pieces, uint64_t count) {
    if (std::ranges::none_of(pieces, [&](const Piece& piece) { return piece.source == Piece::kNull || sources[piece.source].values.validity; })) return {};
    auto out = MutableBuffer::Allocate(budget_, count / 8 + (count % 8 != 0));
    BitWriter writer(out);
    for (const auto [begin, source, size] : pieces) {
      const auto* const valid = source == Piece::kNull ? nullptr : sources[source].values.validity;
      const auto first = source == Piece::kNull ? 0 : sources[source].values.offset + begin;
      if (valid) for (uint64_t i = 0; i < size; ++i) writer.Add(bits::GetBit(valid, first + i));
      else for (uint64_t i = 0; i < size; ++i) writer.Add(source != Piece::kNull);
    }
    if (writer.End()) return {};
    return std::move(out).Freeze();
  }

  std::optional<Column> Structs(const Type& type, const Sources& sources, Pieces& pieces, uint64_t count) {
    // First the vectors that have the fields. A null struct becomes a null of every field, as their vectors do not know it.
    Found found(&resource_);
    Pieces rows(&resource_);
    PieceWriter out_rows(rows);
    for (const auto& piece : pieces) {
      if (piece.source == Piece::kNull) {
        out_rows.AddNulls(piece.count);
        continue;
      }
      const auto& source = sources[piece.source];
      const auto& values = source.values;
      const auto itself = [&] { return found.Of(&source, [&] { return source; }); };
      const bool has_fields = source.column || values.packed_fields;
      if (has_fields && !values.validity) {
        out_rows.Add(itself(), piece.begin, piece.count);
        continue;
      }
      stop_.Add(piece.count * sizeof(int64_t));
      for (uint64_t row = piece.begin; row < piece.begin + piece.count; ++row) {
        if (!IsValid(values, row)) {
          out_rows.AddNulls(1);
        } else if (has_fields) {
          out_rows.Add(itself(), row, 1);
        } else {
          if (!values.nested_rows || !IsKnown(values.nested_rows[row])) return {};
          const auto& value = values.nested_rows[row];
          out_rows.Add(value.packed_fields ? found.Of(value.packed_fields, [&] { return Source(Vector{.packed_fields = value.packed_fields}); })
                                           : found.Of(value.column, [&] { return Source(type, *value.column); }), value.row, 1);
        }
      }
    }
    out_rows.End();
    Free(pieces);
    Column out;
    out.validity = Validity(found.sources, rows, count);
    auto pack_field = [&](size_t i, Pieces piece_rows) -> std::optional<Column> {
      const auto& field = type.fields()[i];
      Sources parts(&resource_);
      for (const auto& [values, column] : found.sources)
        parts.push_back(column ? Source(field.type, column->children->columns[i], values.offset) : Source(values.packed_fields[i]));
      auto packed = Pack(field.type, parts, std::move(piece_rows), count);
      if (!packed) return {};
      return StoredField(field, std::move(*packed));
    };
    std::pmr::vector<Column> fields(&resource_);
    const size_t field_count = type.fields().size();
    for (size_t i = 0; i + 1 < field_count; ++i) {
      auto packed = pack_field(i, Pieces(rows, &resource_));
      if (!packed) return {};
      fields.push_back(std::move(*packed));
    }
    if (field_count > 0) {
      auto packed = pack_field(field_count - 1, std::move(rows));
      if (!packed) return {};
      fields.push_back(std::move(*packed));
    }
    out.children = NestedColumns::Make(budget_, type, count, [&](size_t i) { return std::move(fields[i]); });
    return out;
  }

  // Lists that all have one element in each of the same vectors, as [a, b, c] has. Nothing for others.
  std::optional<Column> ListsAcross(const Type& type, const Sources& sources, const Pieces& pieces, uint64_t count) {
    const auto& item = type.fields().front();
    if (item.type.is_nested()) return {};
    const NestedRow* first = nullptr;
    Pieces rows(&resource_);  // Of these vectors.
    PieceWriter out_rows(rows);
    for (const auto& piece : pieces) {
      if (piece.source == Piece::kNull || !sources[piece.source].values.nested_rows) return {};
      const auto& values = sources[piece.source].values;
      for (uint64_t row = piece.begin; row < piece.begin + piece.count; ++row) {
        const auto& list = values.nested_rows[row];
        if (!IsValid(values, row) || !list.across) return {};
        if (!first) {
          // The keys or values of a map lie across its entries. All rows of these vectors are the same in that.
          if (list.map_projection) return {};
          first = &list;
        }
        if (list.packed_fields != first->packed_fields || list.size != first->size) return {};
        out_rows.Add(0, list.row, 1);
      }
    }
    out_rows.End();
    if (!first) return {};
    const uint64_t width = first->size;
    Column out;
    out.offset_width = type.offset_width();
    auto offsets = MutableBuffer::Allocate(budget_, CheckedSize(count + 1, out.offset_width));
    const auto fill = [&]<class Offset>(Offset) {
      if (width && count > static_cast<uint64_t>(std::numeric_limits<Offset>::max()) / width) ThrowTooLong<Offset>();
      for (uint64_t i = 0; i <= count; ++i) reinterpret_cast<Offset*>(offsets.data())[i] = static_cast<Offset>(i * width);
    };
    out.offset_width == 8 ? fill(int64_t{}) : fill(int32_t{});
    out.offsets = std::move(offsets).Freeze();
    out.children = NestedColumns::Make(budget_, type, count * width, [&](size_t) { return StoredField(item, Across(item.type, {first->packed_fields, CheckedSize(width)}, rows, count)); });
    return out;
  }

  std::optional<Column> Lists(const Type& type, const Sources& sources, Pieces& pieces, uint64_t count) {
    if (auto lists = ListsAcross(type, sources, pieces, count)) return lists;
    const auto& item = type.fields().front();
    Found found(&resource_);
    Pieces elements(&resource_);
    PieceWriter out_elements(elements);
    // These add the elements of a list, and give their number.
    const auto add_stored = [&](const Column& column, uint64_t row) {
      const auto begin = static_cast<uint64_t>(StringOffset(column, row)), end = static_cast<uint64_t>(StringOffset(column, row + 1));
      if (begin != end) out_elements.Add(found.Of(&column, [&] { return Source(item.type, column.children->columns.front()); }), begin, end - begin);
      return end - begin;
    };
    const auto add = [&](const NestedRow& list) -> uint64_t {
      if (list.across) {
        for (uint64_t i = 0; i < list.size; ++i)
          out_elements.Add(found.Of(&list.packed_fields[i], [&] { return Source(list.packed_fields[i]); }), list.row, 1);
      } else if (!list.slice) {
        return add_stored(*list.column, list.column->offset + list.row);
      } else if (list.size) {
        out_elements.Add(found.Of(list.column, [&] { return Source(item.type, list.column->children->columns.front()); }), list.row, list.size);
      }
      return list.size;
    };
    auto offsets = MutableBuffer::Allocate(budget_, CheckedSize(count + 1, type.offset_width()));
    // Most lists have their elements in the same vector as the one before.
    const Vector* same = nullptr;
    uint32_t same_source = 0;
    const auto fill = [&]<class Offset>(Offset) -> std::optional<uint64_t> {
      auto* ends = reinterpret_cast<Offset*>(offsets.data());
      ends[0] = 0;
      uint64_t to = 0;
      for (const auto& piece : pieces) {
        stop_.Add(piece.count * sizeof(int64_t));
        if (piece.source == Piece::kNull) {
          for (uint64_t i = 0; i < piece.count; ++i) AddEnd(ends, to++, 0);
          continue;
        }
        const auto& [values, column] = sources[piece.source];
        for (uint64_t row = piece.begin; row < piece.begin + piece.count; ++row) {
          uint64_t size = 0;
          if (IsValid(values, row)) {
            if (column) {
              size = add_stored(*column, values.offset + row);
            } else {
              if (!values.nested_rows) return {};
              const auto& list = values.nested_rows[row];
              if (!list.encoded.empty() || list.map_projection) return {};
              if (list.packed_fields && !list.across) {
                if (list.packed_fields != same) {
                  same = list.packed_fields;
                  same_source = found.Of(same, [&] { return Source(*same); });
                }
                out_elements.Add(same_source, list.row, size = list.size);
              } else if (IsKnown(list)) {
                size = add(list);
              } else if (list.size) {  // An empty list may have no vector.
                return {};
              }
            }
          }
          AddEnd(ends, to++, size);
        }
      }
      return static_cast<uint64_t>(ends[count]);
    };
    const auto total = type.offset_width() == 8 ? fill(int64_t{}) : fill(int32_t{});
    if (!total) return {};
    out_elements.End();
    Column out;
    out.offset_width = type.offset_width();
    out.offsets = std::move(offsets).Freeze();
    out.validity = Validity(sources, pieces, count);
    Free(pieces);
    auto child = Pack(item.type, found.sources, std::move(elements), *total);
    if (!child) return {};
    out.children = NestedColumns::Make(budget_, type, *total, [&](size_t) { return StoredField(item, std::move(*child)); });
    return out;
  }

  // The elements of lists that each have one in every vector, in these rows of them.
  Column Across(const Type& type, std::span<const Vector> from, const Pieces& rows, uint64_t count) {
    const auto width = from.size();
    if (type.has_byte_offsets()) {
      Sources sources(&resource_);
      for (const auto& vector : from) sources.emplace_back(vector);
      return PackTexts(type, count * width, [&](const auto& copy) {
        for (const auto [begin, source, size] : rows)
          for (uint64_t row = begin; row < begin + size; ++row)
            for (const auto& one : sources) copy(&one, row, 1);
      });
    }
    const bool nullable = std::ranges::any_of(from, [](const Vector& vector) { return vector.validity != nullptr; });
    return PackValues(budget_, type, count * width, nullable, false, [&](const auto& copy) {
      for (size_t column = 0; column < width; ++column) {
        stop_.Add(count * sizeof(int64_t));
        copy(from[column], [&](const auto& fn) {
          uint64_t to = column;
          for (const auto [begin, source, size] : rows)
            for (uint64_t i = 0; i < size; ++i, to += width) fn(to, begin + i);
        });
      }
    });
  }

  Column Texts(const Type& type, const Sources& sources, const Pieces& pieces, uint64_t count) {
    return PackTexts(type, count, [&](const auto& copy) {
      for (const auto [begin, source, size] : pieces) copy(source == Piece::kNull ? nullptr : &sources[source], begin, size);
    });
  }

  // `visit(copy)` calls copy(source, begin, size) for all pieces in their order, and without a source for nulls.
  template <class Visit>
  Column PackTexts(const Type& type, uint64_t count, const Visit& visit) {
    return type.offset_width() == 8 ? PackTextsWithOffsets<int64_t>(count, visit) : PackTextsWithOffsets<int32_t>(count, visit);
  }
  template <class Offset, class Visit>
  Column PackTextsWithOffsets(uint64_t count, const Visit& visit) {
    auto offsets = MutableBuffer::Allocate(budget_, CheckedSize(count + 1, sizeof(Offset)));
    auto* end = reinterpret_cast<Offset*>(offsets.data());
    *end = 0;
    auto bitmap = MutableBuffer::Allocate(budget_, count / 8 + (count % 8 != 0));
    BitWriter validity(bitmap);
    uint64_t total = 0;
    const auto add = [&](bool valid, uint64_t size) {
      validity.Add(valid);
      total += size;
      if (total > static_cast<uint64_t>(std::numeric_limits<Offset>::max()))
        throw EngineError(ErrorCode::ResourceLimit, sizeof(Offset) == 4 ? "byte data exceeds 32-bit offsets" : "byte data exceeds 64-bit offsets");
      *++end = static_cast<Offset>(total);
    };
    // A computed text, or nothing for a null.
    const auto text = [](const Vector& values, uint64_t row) { return IsValid(values, row) ? ReadString(values, row) : std::nullopt; };
    visit([&](const Source* source, uint64_t begin, uint64_t size) {
      stop_.Add(size * sizeof(int64_t));
      if (!source) {
        for (uint64_t i = 0; i < size; ++i) add(false, 0);
      } else if (source->column && !source->HasOwnNulls()) {
        const auto& column = *source->column;
        const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
        begin += source->values.offset;
        auto last = StringOffset(column, begin);
        for (uint64_t i = 0; i < size; ++i) {
          const auto first = std::exchange(last, StringOffset(column, begin + i + 1));
          const bool holds = !valid || bits::GetBit(valid, begin + i);
          add(holds, holds ? static_cast<uint64_t>(last - first) : 0);
        }
      } else {
        for (uint64_t row = begin; row < begin + size; ++row) {
          const auto value = text(source->values, row);
          add(value.has_value(), value ? value->size() : 0);
        }
      }
    });
    auto values = MutableBuffer::Allocate(budget_, CheckedSize(total));
    auto* to = values.data();
    const auto copy = [&](const void* bytes, uint64_t size) {
      stop_.Add(size);
      if (size) std::memcpy(to, bytes, size);
      to += size;
    };
    visit([&](const Source* source, uint64_t begin, uint64_t size) {
      if (!source) return;
      if (source->column && !source->HasOwnNulls()) {
        const auto& column = *source->column;
        const auto* bytes = column.values.data();
        const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
        begin += source->values.offset;
        if (!valid) return copy(bytes + StringOffset(column, begin), static_cast<uint64_t>(StringOffset(column, begin + size) - StringOffset(column, begin)));
        for (uint64_t row = begin; row < begin + size; ++row)
          if (bits::GetBit(valid, row)) copy(bytes + StringOffset(column, row), static_cast<uint64_t>(StringOffset(column, row + 1) - StringOffset(column, row)));
      } else {
        for (uint64_t row = begin; row < begin + size; ++row)
          if (const auto value = text(source->values, row)) copy(value->data(), value->size());
      }
    });
    Column out;
    out.offset_width = sizeof(Offset);
    out.offsets = std::move(offsets).Freeze();
    out.values = std::move(values).Freeze();
    if (!validity.End()) out.validity = std::move(bitmap).Freeze();
    return out;
  }

  Column Values(const Type& type, const Sources& sources, const Pieces& pieces, uint64_t count) {
    const bool gaps = std::ranges::any_of(pieces, [](const Piece& piece) { return piece.source == Piece::kNull; });
    const bool nullable = std::ranges::any_of(sources, [](const Source& source) { return source.values.validity != nullptr; });
    if (sources.size() == 1 && !gaps) {
      return PackValues(budget_, type, count, nullable, gaps, [&](const auto& copy) {
        copy(sources.front().values, [&](const auto& fn) {
          uint64_t to = 0;
          for (const auto [begin, source, size] : pieces) {
            stop_.Add(size * sizeof(int64_t));
            for (uint64_t i = 0; i < size; ++i) fn(to + i, begin + i);
            to += size;
          }
        });
      });
    }
    // Block by block, the pieces of each source follow each other in `next`. So nobody reads all pieces once for each.
    constexpr uint32_t kBlock = 4096;
    std::pmr::vector<uint32_t> heads(sources.size(), 0, &resource_), next(std::min<size_t>(kBlock, pieces.size()), 0, &resource_);
    std::pmr::vector<uint64_t> places(next.size(), 0, &resource_);
    return PackValues(budget_, type, count, nullable, gaps, [&](const auto& copy) {
      uint64_t place = 0;
      for (auto rest = std::span(pieces); !rest.empty(); rest = rest.subspan(std::min<size_t>(kBlock, rest.size()))) {
        const auto block = rest.first(std::min<size_t>(kBlock, rest.size()));
        std::ranges::fill(heads, kBlock);
        for (size_t i = 0; i < block.size(); ++i) places[i] = std::exchange(place, place + block[i].count);
        for (auto i = static_cast<uint32_t>(block.size()); i--;)
          if (block[i].source != Piece::kNull) next[i] = std::exchange(heads[block[i].source], i);
        for (size_t source = 0; source < sources.size(); ++source) {
          if (heads[source] == kBlock) continue;
          copy(sources[source].values, [&](const auto& fn) {
            for (auto i = heads[source]; i != kBlock; i = next[i]) {
              const auto [begin, from, size] = block[i];
              stop_.Add(size * sizeof(int64_t));
              for (uint64_t k = 0, to = places[i]; k < size; ++k) fn(to + k, begin + k);
            }
          });
        }
      }
    });
  }

  const std::shared_ptr<QueryBudget>& budget_;
  const QueryState* query_;
  BudgetResource resource_;
  StopCheck stop_;
};
}  // namespace

std::optional<Column> PackNested(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& values,
                                 uint64_t count, Selection selection, const QueryState* query) {
  Packer packer(budget, query);
  Pieces pieces(packer.resource());
  PieceWriter writer(pieces);
  if (selection) for (const auto row : *selection) writer.Add(0, row, 1);
  else writer.Add(0, 0, count);
  writer.End();
  return packer.Pack(type, Sources({Source(values)}, packer.resource()), std::move(pieces), selection ? selection->size() : count);
}
}  // namespace quixote::detail
