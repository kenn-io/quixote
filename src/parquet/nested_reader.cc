// SPDX-License-Identifier: MIT
#include "nested_reader.h"
#include "nested.h"
#include "nested_copy.h"
#include "hidden_rows.h"
#include "utf8.h"
#include <algorithm>
#include <array>
#include <cstring>
#include <utility>

namespace quixote::detail::parquet_scan {
namespace {
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

// The rows of a nested column: whether each one is there, and where its
// elements start. The end of the last list follows once the leaf is read.
struct Shape {
  explicit Shape(std::pmr::memory_resource* r) : valid(r), offsets(r) {}
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<int64_t> offsets;
  bool operator==(const Shape&) const = default;
};

void CopyBits(const uint8_t* in, size_t from, uint8_t* out, size_t to, size_t count) {
  while (count) {
    const auto n = std::min<size_t>(count, 8 - to % 8);
    unsigned bits = in[from / 8] >> (from % 8);
    if (n > 8 - from % 8) bits |= unsigned(in[from / 8 + 1]) << (8 - from % 8);
    out[to / 8] |= (bits & ((1U << n) - 1)) << (to % 8);
    from += n; to += n; count -= n;
  }
}

Buffer PackBits(const std::shared_ptr<QueryBudget>& budget, std::span<const uint8_t> flags) {
  auto bitmap = MutableBuffer::Allocate(budget, (flags.size() + 7) / 8);
  auto* out = reinterpret_cast<uint8_t*>(bitmap.data());
  size_t i = 0;
  for (; i + 8 <= flags.size(); i += 8) {
    uint64_t word;
    std::memcpy(&word, flags.data() + i, 8);
    out[i / 8] = (word * 0x0102040810204080U) >> 56;  // Moves the low bit of byte n to bit 56 + n.
  }
  if (i < flags.size()) out[i / 8] = 0;
  for (; i < flags.size(); ++i) out[i / 8] |= flags[i] << (i % 8);
  return std::move(bitmap).Freeze();
}

struct Part { Column column; size_t rows; };

// Join the pieces that the pages of a leaf were read in.
Column JoinParts(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<Part> parts) {
  size_t rows = 0, bytes = 0;
  bool nullable = false;
  for (const auto& [column, count] : parts) {
    rows += count;
    nullable |= column.validity.size() != 0;
    if (type.has_byte_offsets()) bytes += StringOffset(column, column.offset + count) - StringOffset(column, column.offset);
  }
  Column result;
  MutableBuffer validity, values, offsets;
  if (nullable) {
    validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
  }
  const auto width = type.has_byte_offsets() ? 0 : ValueBitWidth(type) / 8;
  if (type.has_byte_offsets()) {
    if (type.offset_width() == 4 && bytes > INT32_MAX)
      throw EngineError(ErrorCode::ResourceLimit, "byte data exceeds 32-bit offsets");
    result.offset_width = type.offset_width();
    offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, result.offset_width));
    std::memset(offsets.data(), 0, result.offset_width);
    values = MutableBuffer::Allocate(budget, bytes);
  } else {
    values = MutableBuffer::Allocate(budget, width ? CheckedSize(rows, width) : (rows + 7) / 8);
    if (!width && rows) std::memset(values.data(), 0, values.size());
  }
  size_t row = 0, end = 0;
  for (auto& [column, count] : parts) {
    if (nullable) {
      auto* out = reinterpret_cast<uint8_t*>(validity.data());
      static constexpr std::array<uint8_t, 2> kValid{0xff, 0xff};
      if (column.validity.size())
        CopyBits(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset, out, row, count);
      else for (size_t i = 0; i < count;) {
        const auto n = std::min<size_t>(count - i, 8);
        CopyBits(kValid.data(), 0, out, row + i, n);
        i += n;
      }
    }
    if (type.has_byte_offsets()) {
      const auto first = StringOffset(column, column.offset);
      const auto size = StringOffset(column, column.offset + count) - first;
      auto move = [&]<class Offset>() {
        const auto* in = reinterpret_cast<const Offset*>(column.offsets.data()) + column.offset + 1;
        auto* out = reinterpret_cast<Offset*>(offsets.data()) + row + 1;
        const auto shift = static_cast<Offset>(int64_t(end) - first);
        for (size_t i = 0; i < count; ++i) out[i] = in[i] + shift;
      };
      if (result.offset_width == 8) move.template operator()<int64_t>();
      else move.template operator()<int32_t>();
      if (size) std::memcpy(values.data() + end, column.values.data() + first, size);
      end += size;
    } else if (!width) {
      CopyBits(reinterpret_cast<const uint8_t*>(column.values.data()), column.offset,
               reinterpret_cast<uint8_t*>(values.data()), row, count);
    } else if (column.value_width) {
      auto widen = [&]<class Word>() {
        // The values of a page can start at any byte.
        const auto* in = column.values.data() + column.offset * sizeof(Word);
        auto* out = reinterpret_cast<Int128*>(values.data()) + row;
        for (size_t i = 0; i < count; ++i) {
          Word value;
          std::memcpy(&value, in + i * sizeof(Word), sizeof(Word));
          out[i] = value;
        }
      };
      if (column.value_width == 8) widen.template operator()<int64_t>();
      else widen.template operator()<int32_t>();
    } else if (count) {
      std::memcpy(values.data() + row * width, column.values.data() + column.offset * width, count * width);
    }
    row += count;
    column = {};  // Its page need not outlive the copy.
  }
  result.values = std::move(values).Freeze();
  result.validity = std::move(validity).Freeze();
  result.offsets = std::move(offsets).Freeze();
  return result;
}

struct Node {
  Node(const Field& field, const Type& type, std::pmr::memory_resource* r) : field(field), type(type), shape(r), children(r) {
    for (size_t c = 0; c < type.fields().size(); ++c) children.emplace_back(field.type.fields()[c], type.fields()[c].type, r);
  }
  const Field& field;  // In the file.
  const Type& type;    // Of the values.
  Shape shape;
  bool initialized = false;
  std::pmr::vector<Node> children;
  Column values;
  uint64_t rows = 0;  // of values

  Column Finish(const std::shared_ptr<QueryBudget>& budget, uint64_t rows) {
    if (!type.is_nested()) {
      if (this->rows != rows) Invalid("Parquet nested child length disagrees");
      return std::move(values);
    }
    if (shape.valid.size() != rows) Invalid("Parquet nested child length disagrees");
    if (std::ranges::find(shape.valid, 0) != shape.valid.end())
      values.validity = PackBits(budget, shape.valid);
    auto child_rows = rows;
    if (type.has_list_offsets()) {
      values.offset_width = type.offset_width();
      auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, values.offset_width));
      child_rows = shape.offsets.back();
      if (values.offset_width == 8) std::memcpy(offsets.data(), shape.offsets.data(), offsets.size());
      else {
        if (child_rows > INT32_MAX) Invalid("Parquet list exceeds 32-bit offsets");
        std::ranges::copy(shape.offsets, reinterpret_cast<int32_t*>(offsets.data()));
      }
      values.offsets = std::move(offsets).Freeze();
    }
    values.children = NestedColumns::Make(budget, type, child_rows, [&](size_t c) {
      return StoredField(type.fields()[c], children[c].Finish(budget, child_rows));
    });
    return std::move(values);
  }
};

// A nested field on the way to a leaf. An event starts a row of it if it
// repeats nothing inside the field, and reaches it if its definition is at
// least `parent`: that of an element of the list around the field.
struct LevelStep {
  Node& node;
  Shape shape;
  int16_t definition, repetition, parent;
  int64_t elements = 0;
};
}

// A repeated element adds one definition and one repetition level. Each
// leaf independently describes its ancestors. Siblings must agree on the
// validity and element counts of every shared ancestor, even across pages.
struct NestedReader::Assembly {
  // Turns the levels of each page into rows of the fields above the leaf.
  struct Levels final : PageLevels {
    Levels(std::pmr::memory_resource* r, const ParquetLeaf& leaf, const HiddenRows* hidden, uint64_t first_row,
           uint64_t end_row, HiddenRows::CancelCheck cancelled = {})
        : PageLevels(r, leaf), steps(r), hidden(hidden), cancelled(cancelled),
          next_row(first_row), end_row(end_row), hidden_cursor(r) {
      if (hidden) hidden_cursor.Reset(hidden->From(first_row));
    }
    std::pmr::vector<LevelStep> steps;
    int16_t element = 0;    // The definition that an event with a leaf value has at least.
    int16_t previous = -1;  // The definition of the last event, on any page.
    bool started = false;
    // Only for text of which some rows are hidden. Then `repetitions` says after Take() which of the events with a
    // leaf value on this page are of a row to see.
    const HiddenRows* hidden;
    HiddenRows::CancelCheck cancelled;
    uint64_t next_row, end_row;
    HiddenRows::Cursor hidden_cursor;
    bool row_hidden = false;
    size_t events_read = 0;

    void MarkVisible() {
      events_read = 0;
      for (auto& repetition : repetitions) {
        if (!repetition) {
          if (next_row >= end_row) Invalid("Parquet nested page has more rows than the row group");
          row_hidden = hidden->IsHidden(hidden_cursor, next_row, end_row, cancelled);
          ++next_row;
        }
        repetition = !row_hidden;
      }
    }
    // Those among the next `count` events with a leaf value.
    void NextVisible(uint32_t count, std::pmr::vector<uint32_t>& out) {
      out.clear();
      for (uint32_t event = 0; event < count; ++event)
        if (repetitions[events_read + event]) out.push_back(event);
      events_read += count;
    }

    void Take() override {
      if (definitions.empty()) return;
      if (!std::exchange(started, true) && repetitions.front())
        Invalid("first Parquet leaf event continues a previous row");
      for (auto& step : steps) {
        if (step.node.field.type.has_list_offsets()) AddRows<true>(step);
        else AddRows<false>(step);
      }
      previous = definitions.back();
      if (hidden) MarkVisible();
      if (!element) return;
      size_t kept = 0;
      if (hidden)
        for (size_t i = 0, to = 0; i < definitions.size(); ++i) {
          repetitions[to] = repetitions[i];
          to += definitions[i] >= element;
        }
      for (const auto definition : definitions) {
        definitions[kept] = definition;
        kept += definition >= element;
      }
      definitions.resize(kept);
    }

    template <bool List>
    void AddRows(LevelStep& step) {
      auto& [valid, offsets] = step.shape;
      const auto events = definitions.size();
      auto row = valid.size();
      // Every event writes the next row, but only the start of one keeps it.
      valid.resize(row + events);
      if (List) offsets.resize(row + events);
      auto* const flags = valid.data();
      auto* const starts = offsets.data();
      const auto* const defs = definitions.data();
      const auto* const reps = repetitions.data();
      const int own = step.definition, repetition = step.repetition, parent = step.parent;
      auto elements = step.elements;
      int before = previous;
      bool absent = false;
      for (size_t i = 0; i < events; ++i) {
        const int definition = defs[i], repeated = reps[i];
        flags[row] = definition >= own;
        if (List) {
          starts[row] = elements;
          elements += (definition > own) & (repeated <= repetition + 1);
          absent |= (repeated > repetition) & ((definition <= own) | (before <= own));
          before = definition;
        }
        row += (repeated <= repetition) & (definition >= parent);
      }
      if (absent) Invalid("Parquet repetition continues an absent element");
      step.elements = elements;
      valid.resize(row);
      if (List) offsets.resize(row);
    }
  };

  Assembly(BudgetResource& resource, std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder, const Field& field, const Type& type, int64_t rows,
           std::span<const NestedLeaf> leaves, std::vector<ColumnRange> ranges, int64_t footer,
           std::string_view column, std::string_view file, const HiddenRows* hidden, uint64_t first_row,
           HiddenRows::CancelCheck cancelled)
      : budget(std::move(budget)), resource(resource), decoder(decoder), rows(rows), footer(footer), column(column), file(file),
        hidden(hidden && hidden->Count(first_row, first_row + rows, cancelled) ? hidden : nullptr),
        cancelled(cancelled), first_row(first_row),
        leaves(leaves), ranges(std::move(ranges)), root(field, type, &resource), scratch(&resource), indices(&resource), visible(&resource), parts(&resource) {}
  std::shared_ptr<QueryBudget> budget;
  BudgetResource& resource;
  ZstdDecoder& decoder;
  int64_t rows, footer;
  std::string_view column, file;
  const HiddenRows* hidden;
  HiddenRows::CancelCheck cancelled;
  uint64_t first_row;
  std::span<const NestedLeaf> leaves;
  std::vector<ColumnRange> ranges;
  Node root;
  std::pmr::vector<int16_t> scratch;
  std::pmr::vector<uint32_t> indices, visible;
  std::pmr::vector<Part> parts;
  std::optional<ColumnReader> reader;
  std::optional<Levels> levels;
  Node* values = nullptr;  // of the leaf that is being read
  size_t leaf = 0;
  bool computing = true;

  void Begin(PageInput& input) {
    const auto& path = leaves[leaf].path;
    const auto& range = ranges[leaf];
    if (range.values < rows || (!path.repetition && range.values != rows))
      Invalid("Parquet leaf count disagrees with row group");
    range.Validate(range.values, footer);
    input = PageInput(budget, range.offset, range.length);
    levels.emplace(&resource, path, path.type.has_byte_offsets() ? hidden : nullptr, first_row,
                   first_row + static_cast<uint64_t>(rows), cancelled);
    values = &root;
    int16_t definition = 0, repetition = 0;
    for (const auto child : path.children) {
      definition += values->field.nullable;
      levels->steps.push_back({*values, Shape(&resource), definition, repetition, levels->element});
      if (values->field.type.has_list_offsets()) {
        levels->element = ++definition;
        ++repetition;
      }
      values = &values->children[child];
    }
    reader.emplace(budget, decoder, values->type, path.definition, range.values,
                   range.codec, leaves[leaf].encoding);
    reader->SetPageLevels(*levels);
    reader->SetSource(column, file);
  }

  void FinishLeaf() {
    for (auto& step : levels->steps) {
      auto& node = step.node;
      if (node.field.type.has_list_offsets()) step.shape.offsets.push_back(step.elements);
      if (!node.initialized) {
        node.shape = std::move(step.shape);
        node.initialized = true;
      } else if (node.shape != step.shape) Invalid("Parquet sibling levels disagree");
    }
    size_t count = 0;
    for (const auto& part : parts) count += part.rows;
    if (parts.size() == 1 && !parts.front().column.value_width) values->values = std::move(parts.front().column);
    else values->values = JoinParts(budget, values->type, parts);
    values->rows = count;
    parts.clear();
    reader.reset();
    levels.reset();
    ++leaf;
  }
};

NestedReader::NestedReader(std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder, const Field& field,
                           const Type& type, int64_t rows, std::span<const NestedLeaf> leaves,
                           std::vector<ColumnRange> ranges, int64_t footer, std::string_view column, std::string_view file,
                           const HiddenRows* hidden, uint64_t first_row, HiddenRows::CancelCheck cancelled)
    : resource_(budget),
      assembly_(std::allocate_shared<Assembly>(std::pmr::polymorphic_allocator<Assembly>(&resource_),
          resource_, std::move(budget), decoder, field, type, rows, leaves, std::move(ranges), footer, column, file,
          hidden, first_row, cancelled)) {}
NestedReader::~NestedReader() = default;
bool NestedReader::owns_decoder() const {
  return assembly_ && assembly_->reader && assembly_->reader->owns_decoder();
}

bool NestedReader::computing() const { return assembly_ && assembly_->computing; }

bool NestedReader::Prepare(PageInput& input, size_t& quantum) {
  if (!assembly_) return true;
  auto& a = *assembly_;
  if (!a.reader) a.Begin(input);
  if (a.reader->RowsLeft()) {
    if (!a.reader->Prepare(input, quantum)) {
      a.computing = a.reader->decoding();
      return false;
    }
    if (const auto n = a.reader->BatchSize()) {
      if (a.levels->hidden) {
        a.levels->NextVisible(n, a.visible);
        a.parts.push_back({a.reader->ReadSpread(n, a.visible, a.scratch, a.indices), n});
      } else {
        a.parts.push_back({a.reader->Read(n, a.scratch), n});
      }
    }
  }
  if (!a.reader->RowsLeft()) {
    if (!input.FinishChunk()) {
      a.computing = false;
      return false;
    }
    a.FinishLeaf();
  }
  if (a.leaf < a.leaves.size()) { a.computing = true; return false; }
  result_ = a.root.Finish(a.budget, a.rows);
  assembly_.reset();
  return true;
}
}
