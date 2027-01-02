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

struct LevelStep;

struct Node {
  Node(const Field& field, const Type& type, std::pmr::memory_resource* r) : field(field), type(type), children(r) {
    for (size_t c = 0; c < type.fields().size(); ++c) children.emplace_back(field.type.fields()[c], type.fields()[c].type, r);
  }
  const Field& field;  // In the file.
  const Type& type;    // Of the values.
  // What the first leaf of the piece says about its rows. The others must say the same.
  const LevelStep* step = nullptr;
  std::pmr::vector<Node> children;
  Column values;
  uint64_t rows = 0;  // of values

  Column Finish(const std::shared_ptr<QueryBudget>& budget, uint64_t rows);
};

// A nested field on the way to a leaf. An event starts a row of it if it
// repeats nothing inside the field, and reaches it if its definition is at
// least `parent`: that of an element of the list around the field.
//
// Its rows have numbers that go on from page to page. Here are those from `first` on: whether each is there, and the number of its first
// element. A piece has those between `from` and `to`.
struct LevelStep {
  LevelStep(Node& node, std::pmr::memory_resource* r, int16_t definition, int16_t repetition, int16_t parent)
      : node(node), valid(r), offsets(r), definition(definition), repetition(repetition), parent(parent) {}
  Node& node;
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<int64_t> offsets;
  int16_t definition, repetition, parent;
  int64_t elements = 0, first = 0, from = 0, to = 0;

  bool is_list() const { return node.field.type.has_list_offsets(); }
  int64_t end() const { return first + static_cast<int64_t>(valid.size()); }
  // The number of the first element of a row, or of the next one to come.
  int64_t Start(int64_t row) const { return row < end() ? offsets[static_cast<size_t>(row - first)] : elements; }
  std::span<const uint8_t> flags() const { return std::span(valid).subspan(static_cast<size_t>(from - first), static_cast<size_t>(to - from)); }
  // Forgets the rows before this one.
  void Drop(int64_t row) {
    const auto count = std::min(row, end()) - first;
    if (count <= 0) return;
    valid.erase(valid.begin(), valid.begin() + count);
    if (is_list()) offsets.erase(offsets.begin(), offsets.begin() + count);
    first += count;
  }
  bool operator==(const LevelStep& other) const {
    if (!std::ranges::equal(flags(), other.flags())) return false;
    if (!is_list()) return true;
    const auto shift = Start(from) - other.Start(other.from);
    const auto* const starts = offsets.data() + (from - first);
    const auto* const others = other.offsets.data() + (other.from - other.first);
    int64_t differ = Start(to) - other.Start(other.to) - shift;
    for (int64_t row = 0; row < to - from; ++row) differ |= starts[row] - others[row] - shift;
    return !differ;
  }
};

Column Node::Finish(const std::shared_ptr<QueryBudget>& budget, uint64_t rows) {
  if (!type.is_nested()) {
    if (this->rows != rows) Invalid("Parquet nested child length disagrees");
    return std::exchange(values, {});
  }
  const auto flags = step->flags();
  if (flags.size() != rows) Invalid("Parquet nested child length disagrees");
  if (std::ranges::find(flags, 0) != flags.end()) values.validity = PackBits(budget, flags);
  auto child_rows = rows;
  if (type.has_list_offsets()) {
    values.offset_width = type.offset_width();
    auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, values.offset_width));
    const auto base = step->Start(step->from);
    child_rows = static_cast<uint64_t>(step->Start(step->to) - base);
    if (values.offset_width == 4 && child_rows > INT32_MAX) Invalid("Parquet list exceeds 32-bit offsets");
    const auto write = [&]<class Offset>(Offset* out) {
      const auto* const starts = step->offsets.data() + (step->from - step->first);
      for (size_t row = 0; row < rows; ++row) out[row] = static_cast<Offset>(starts[row] - base);
      out[rows] = static_cast<Offset>(child_rows);
    };
    if (values.offset_width == 8) write(reinterpret_cast<int64_t*>(offsets.data()));
    else write(reinterpret_cast<int32_t*>(offsets.data()));
    values.offsets = std::move(offsets).Freeze();
  }
  values.children = NestedColumns::Make(budget, type, child_rows, [&](size_t c) {
    return StoredField(type.fields()[c], children[c].Finish(budget, child_rows));
  });
  return std::exchange(values, {});
}
}

// A repeated element adds one definition and one repetition level. Each
// leaf independently describes its ancestors. Siblings must agree on the
// validity and element counts of every shared ancestor, even across pages.
//
// The rows come in pieces, and a piece ends where a row does. The leaf with the most bytes says how many rows the next one has: those
// that its page has, or some of them, or those of several pages if they have few. The other leaves follow. Between two pieces each leaf keeps
// its page and its dictionary. A page is unpacked before another leaf goes on, so they can share the decoder.
struct NestedReader::Assembly {
  // Turns the levels of each page into rows of the fields above the leaf.
  struct Levels final : PageLevels {
    Levels(std::pmr::memory_resource* r, const ParquetLeaf& leaf, const HiddenRows* hidden, uint64_t first_row)
        : PageLevels(r, leaf), steps(r), hidden(hidden), next_row(first_row),
          hidden_at(hidden ? hidden->From(first_row) : 0) {}
    std::pmr::vector<LevelStep> steps;
    int16_t element = 0;    // The definition that an event with a leaf value has at least.
    int16_t previous = -1;  // The definition of the last event, on any page.
    bool closed = true;     // The last row cannot go on in the next page. Without lists no row can.
    // Only for text of which some rows are hidden. Then `repetitions` says after Take() which of the events with a
    // leaf value on this page are of a row to see.
    const HiddenRows* hidden;
    uint64_t next_row;
    size_t hidden_at;
    bool row_hidden = false;
    size_t events_read = 0;
    int64_t values_passed = 0;
    bool started = false;
    [[noreturn]] void Continues() const {
      Invalid(started ? "a Parquet page continues a row that has ended" : "first Parquet leaf event continues a previous row");
    }

    // How many rows of the column have begun, and how many of these are all there.
    int64_t begun() const { return steps.front().end(); }
    int64_t whole() const { return begun() - !closed; }
    // The piece ends before this row, and the next one begins there. All rows before it are whole.
    void SetEnd(int64_t row) {
      for (auto& step : steps) {
        step.to = row;
        if (step.is_list()) row = step.Start(row);
      }
    }
    void Begin() { for (auto& step : steps) step.from = step.to; }
    // The number of the first value of a row.
    int64_t ValueOf(int64_t row) const {
      for (const auto& step : steps) if (step.is_list()) row = step.Start(row);
      return row;
    }
    void Drop(bool all) { for (auto& step : steps) step.Drop(all ? step.end() : step.from); }
    void Pass(int64_t rows, bool within) override {
      if (closed && within) Continues();
      taken = started = true;
      closed = whole_rows || !max_rep;
      previous = INT16_MAX;  // Nobody knows. So the next page is not checked for what goes on behind a list that is not there.
      next_row += static_cast<uint64_t>(rows);
      // None of its rows is here. What is inside of a list goes on with the next number, since nobody knows how much of it there was.
      for (auto& step : steps) {
        step.first += rows;
        if (step.is_list()) return;
      }
      values_passed += rows;
    }

    void MarkVisible() {
      events_read = 0;
      for (auto& repetition : repetitions) {
        if (!repetition) {
          row_hidden = hidden->NextVisible(hidden_at, next_row) != next_row;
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
      taken = true;
      if (definitions.empty()) return;
      if (closed && repetitions.front()) Continues();
      closed = whole_rows || !max_rep;
      started = true;
      for (auto& step : steps) {
        if (step.is_list()) AddRows<true>(step);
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
      auto& valid = step.valid;
      auto& offsets = step.offsets;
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

  struct Leaf {
    Leaf(const ColumnRange& range, const std::shared_ptr<QueryBudget>& budget) : range(range), input(budget, range.offset, range.length) {}
    ColumnRange range;
    PageInput input;  // While another leaf is read. That of the one that is being read is with the caller.
    std::optional<Levels> levels;
    std::optional<ColumnReader> reader;
    Node* values = nullptr;
    int64_t position = 0;  // The number of its next value.

    // Whether all its pages were loaded.
    bool ended() const { return reader->RowsLeft() == reader->PageRowsLeft(); }
    bool HasWhole(int64_t row) const { return levels->whole() >= row || (ended() && levels->begun() >= row); }
  };

  Assembly(BudgetResource& resource, std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder, const Field& field, const Type& type, int64_t rows,
           std::span<const NestedLeaf> paths, std::vector<ColumnRange> ranges, int64_t footer,
           std::string_view column, std::string_view file, const HiddenRows* hidden, uint64_t first_row)
      : budget(std::move(budget)), resource(resource), decoder(decoder), rows(rows), footer(footer), column(column), file(file),
        hidden(hidden && hidden->Count(first_row, first_row + rows) ? hidden : nullptr), first_row(first_row),
        paths(paths), root(field, type, &resource), leaves(&resource), order(&resource), scratch(&resource), indices(&resource), visible(&resource), parts(&resource) {
    double all = 0, most = -1;
    leaves.reserve(ranges.size());
    for (size_t i = 0; i < ranges.size(); ++i) {
      leaves.emplace_back(ranges[i], this->budget);
      const auto bytes = LeafBytes(paths[i], ranges[i]);
      all += bytes;
      if (bytes > most) most = bytes, leader = i;
    }
    value_bytes = all / static_cast<double>(std::max<int64_t>(ranges[leader].values, 1));
    order.push_back(leader);
    for (size_t i = 0; i < ranges.size(); ++i) if (i != leader) order.push_back(i);
  }
  std::shared_ptr<QueryBudget> budget;
  BudgetResource& resource;
  ZstdDecoder& decoder;
  int64_t rows, footer;
  std::string_view column, file;
  const HiddenRows* hidden;
  uint64_t first_row;
  std::span<const NestedLeaf> paths;
  Node root;
  std::pmr::vector<Leaf> leaves;
  std::pmr::vector<size_t> order;  // In which the leaves are read.
  size_t leader = 0;
  double value_bytes = 0;  // What one value of the leader takes, with those of the others that belong to it.
  std::pmr::vector<int16_t> scratch;
  std::pmr::vector<uint32_t> indices, visible;
  std::pmr::vector<Part> parts;
  bool computing = true;
  // The piece that is being made.
  int64_t begin = 0;       // Its first row.
  int64_t end = -1;        // The row after it, once that is known.
  int64_t at_least = 0;    // The values of the rows before this one have been read already.
  size_t at = 0;           // In `order`.
  bool open = false, passes = false;

  void Open(size_t index) {
    auto& leaf = leaves[index];
    const auto& path = paths[index].path;
    const auto& range = leaf.range;
    if (range.values < rows || (!path.repetition && range.values != rows))
      Invalid("Parquet leaf count disagrees with row group");
    range.Validate(range.values, footer);
    leaf.levels.emplace(&resource, path, path.type.has_byte_offsets() ? hidden : nullptr, first_row);
    auto& levels = *leaf.levels;
    auto* values = &root;
    int16_t definition = 0, repetition = 0;
    for (const auto child : path.children) {
      definition += values->field.nullable;
      levels.steps.emplace_back(*values, &resource, definition, repetition, levels.element);
      if (values->field.type.has_list_offsets()) {
        levels.element = ++definition;
        ++repetition;
      }
      values = &values->children[child];
    }
    leaf.values = values;
    leaf.reader.emplace(budget, decoder, values->type, path.definition, range.values,
                        range.codec, paths[index].encoding);
    leaf.reader->SetPageLevels(levels);
    leaf.reader->SetSource(column, file);
  }

  // Where the piece ends, if the leader has enough rows for it.
  void ChooseEnd(const Leaf& leaf) {
    const auto& levels = *leaf.levels;
    const auto whole = leaf.ended() ? levels.begun() : levels.whole();
    const auto& limits = NestedPieces();
    const auto most = std::min(whole, begin + limits.rows.load(std::memory_order_relaxed));
    if (most <= begin || whole < at_least) return;
    const auto first = levels.ValueOf(begin);
    const auto bytes = static_cast<double>(limits.bytes.load(std::memory_order_relaxed));
    const auto fits = [&](int64_t row) { return static_cast<double>(levels.ValueOf(row) - first) * value_bytes <= bytes; };
    auto last = most;
    if (!fits(most)) {
      // The last row with which it fits, or the first one.
      auto low = begin;
      for (auto high = most; high - low > 1;) {
        const auto middle = low + (high - low) / 2;
        (fits(middle) ? low : high) = middle;
      }
      last = std::max(low, begin + 1);
    } else if (most == whole && !leaf.ended() && whole - begin < limits.few_rows.load(std::memory_order_relaxed)) {
      return;  // A few rows more do not cost much, and many small batches do.
    }
    end = std::max(last, std::max(at_least, begin + 1));
  }

  // Reads up to `count` values of the page.
  void Read(Leaf& leaf, int64_t count) {
    auto& reader = *leaf.reader;
    const auto n = static_cast<uint32_t>(std::min<int64_t>(count, reader.BatchSize()));
    if (leaf.levels->hidden) {
      leaf.levels->NextVisible(n, visible);
      parts.push_back({reader.ReadSpread(n, visible, scratch, indices), n});
    } else {
      parts.push_back({reader.Read(n, scratch), n});
    }
    leaf.position += n;
  }

  void Skip(Leaf& leaf, int64_t count) {
    const auto n = static_cast<uint32_t>(std::min<int64_t>(count, leaf.reader->BatchSize()));
    leaf.reader->Skip(n, scratch, indices);
    leaf.levels->events_read += n;
    leaf.position += n;
  }

  // One step of a leaf. True once it has all that the piece needs.
  bool Advance(Leaf& leaf, PageInput& input, size_t& quantum) {
    auto& levels = *leaf.levels;
    auto& reader = *leaf.reader;
    computing = true;
    if (end < 0) ChooseEnd(leaf);
    if (end >= 0 && leaf.HasWhole(end)) {
      const auto left = levels.ValueOf(end) - leaf.position;
      if (left > reader.PageRowsLeft()) throw EngineError(ErrorCode::Internal, "the values of a nested column are not where its rows are");
      if (left > 0) {
        passes ? Skip(leaf, left) : Read(leaf, left);
        if (leaf.position < levels.ValueOf(end)) return false;
      }
      if (end < rows) return true;
      if (!leaf.ended() || levels.begun() != rows) Invalid("Parquet nested child length disagrees");
      reader.CheckEnd();
      computing = false;
      return input.FinishChunk();
    }
    // It needs another page. The values that are left in this one come first.
    if (const auto left = reader.PageRowsLeft()) {
      if (!passes) {
        Read(leaf, left);
        return false;
      }
      leaf.position += left;
      reader.DropPage();
    }
    if (leaf.ended()) Invalid("Parquet nested child length disagrees");
    at_least = std::max(at_least, levels.begun());
    levels.Drop(passes);
    levels.taken = false;
    levels.to_pass = passes ? end - levels.begun() : 0;
    // The header of a page does not say whether the page goes on with the row before.
    if (!reader.Prepare(input, quantum, levels.closed ? static_cast<uint64_t>(levels.to_pass) : 0)) computing = reader.decoding();
    leaf.position += std::exchange(levels.values_passed, 0);
    return false;
  }

  void FinishLeaf(Leaf& leaf) {
    leaf.levels->SetEnd(end);
    if (!passes) {
      for (auto& step : leaf.levels->steps) {
        if (!step.node.step) step.node.step = &step;
        else if (!(*step.node.step == step)) Invalid("Parquet sibling levels disagree");
      }
      size_t count = 0;
      for (const auto& part : parts) count += part.rows;
      if (parts.size() == 1 && !parts.front().column.value_width) leaf.values->values = std::move(parts.front().column);
      else leaf.values->values = JoinParts(budget, leaf.values->type, parts);
      leaf.values->rows = count;
      parts.clear();
    }
  }

  static void Forget(Node& node) {
    node.step = nullptr;
    for (auto& child : node.children) Forget(child);
  }
};

PieceLimits& NestedPieces() {
  static PieceLimits limits;
  return limits;
}

double LeafBytes(const NestedLeaf& leaf, const ColumnRange& column) {
  const auto positive = [](int64_t n) { return static_cast<double>(std::max<int64_t>(n, 0)); };
  const auto& type = leaf.path.type;
  const auto values = positive(column.values);
  if (!type.has_byte_offsets()) return values * ValueBitWidth(type) / 8;
  // A text in a dictionary is in the file only once. If the file does not tell how long they are together, this is a guess.
  constexpr double kUsualText = 32;
  const auto texts = column.logical_string_bytes >= 0 ? positive(column.logical_string_bytes)
      : leaf.encoding.fixed ? values * static_cast<double>(leaf.encoding.fixed_length())
      : std::max(positive(column.uncompressed_bytes), values * kUsualText);
  return values * type.offset_width() + texts;
}
NestedReader::NestedReader(std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder, const Field& field,
                           const Type& type, int64_t rows, std::span<const NestedLeaf> leaves,
                           std::vector<ColumnRange> ranges, int64_t footer, std::string_view column, std::string_view file,
                           const HiddenRows* hidden, uint64_t first_row)
    : resource_(budget),
      assembly_(std::allocate_shared<Assembly>(std::pmr::polymorphic_allocator<Assembly>(&resource_),
          resource_, std::move(budget), decoder, field, type, rows, leaves, std::move(ranges), footer, column, file, hidden, first_row)) {}
NestedReader::~NestedReader() = default;
bool NestedReader::owns_decoder() const {
  const auto& a = *assembly_;
  if (!a.open) return false;
  const auto& reader = a.leaves[a.order[a.at]].reader;
  return reader && reader->owns_decoder();
}

bool NestedReader::computing() const { return assembly_->computing; }

bool NestedReader::passes() const { return assembly_->open && assembly_->passes; }

std::vector<NestedReader::LeafRest> NestedReader::Rest(const PageInput& input) const {
  const auto& a = *assembly_;
  std::vector<LeafRest> rest;
  const size_t count = a.order.size(), first = a.open ? a.at : 0;
  for (size_t i = 0; i < count; ++i) {
    const auto at = a.order[(first + i) % count];
    const auto& range = a.leaves[at].range;
    // Nobody has checked the place of a leaf yet that was not read before.
    if (range.offset < 0 || range.length < 0 || range.length > a.footer - std::min(range.offset, a.footer)) continue;
    const auto& own = a.open && i == 0 ? input : a.leaves[at].input;
    const FileRange left{own.next_offset(), own.part_end()};
    if (left.size() <= 0) continue;
    // Nobody knows how long the pages are if the file does not tell how many there are. Most have up to a megabyte.
    const auto dictionary = std::clamp<int64_t>(range.dictionary_bytes, 0, range.length);
    const auto values = range.length - dictionary;
    const auto page = (range.data_pages > 0 ? values / range.data_pages : int64_t{1} << 20) + static_cast<int64_t>(PageInput::kLookahead);
    auto soon = page + std::max<int64_t>(range.offset + dictionary - left.begin, 0);
    // A leaf that had its turn already goes on behind these rows.
    if (a.open && a.passes && a.rows && first + i < count)
      soon = std::max(soon, range.offset + dictionary + static_cast<int64_t>(static_cast<double>(values) * static_cast<double>(a.end) / static_cast<double>(a.rows)) + page - left.begin);
    rest.push_back({left, page, std::min(soon, left.size())});
  }
  return rest;
}

bool NestedReader::Prepare(PageInput& input, size_t& quantum, uint64_t skip_rows) {
  auto& a = *assembly_;
  if (!a.open) {
    result_ = {};
    a.open = true;
    a.passes = skip_rows != 0;
    a.end = a.passes ? a.begin + static_cast<int64_t>(std::min<uint64_t>({skip_rows, static_cast<uint64_t>(a.rows - a.begin), INT32_MAX})) : -1;
    a.at_least = a.begin;
    a.at = 0;
    // Nobody needs the rest of the column.
    if (a.passes && a.end == a.rows) a.at = a.order.size();
    else input = std::move(a.leaves[a.leader].input);
  } else if (a.passes && a.begin + static_cast<int64_t>(std::min<uint64_t>(skip_rows, INT32_MAX)) < a.end) {
    // It has passed rows that somebody needs now. Nobody asks so: what a scan skips only gets more while it waits.
    throw EngineError(ErrorCode::Internal, "fewer rows of a nested column are to be passed than before");
  }
  while (a.at < a.order.size()) {
    const auto index = a.order[a.at];
    auto& leaf = a.leaves[index];
    if (!leaf.reader) {
      a.Open(index);
      input.SetRepeated(a.paths[index].path.repetition != 0);
    }
    if (!a.Advance(leaf, input, quantum)) return false;
    a.FinishLeaf(leaf);
    leaf.input = std::exchange(input, PageInput(a.budget, 0, 0));
    if (++a.at < a.order.size()) {
      input = std::move(a.leaves[a.order[a.at]].input);
      a.computing = true;
      return false;
    }
  }
  rows_ = static_cast<uint32_t>(a.end - a.begin);
  skipped_ = a.passes;
  if (!a.passes) {
    result_ = a.root.Finish(a.budget, rows_);
    Assembly::Forget(a.root);
  }
  for (auto& leaf : a.leaves) if (leaf.levels) leaf.levels->Begin();
  a.begin = a.end;
  a.open = false;
  return true;
}
}
