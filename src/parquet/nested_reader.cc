// SPDX-License-Identifier: MIT
#include "nested_reader.h"
#include "nested.h"
#include "nested_copy.h"
#include "vendor/arrow/bit_util.h"

namespace quixote::detail::parquet_scan {
namespace {
[[noreturn]] void Invalid(const char* message) { throw EngineError(ErrorCode::Invalid, message); }

struct Shape {
  explicit Shape(std::pmr::memory_resource* r) : valid(r), ends(r) {}
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<int64_t> ends;
  bool operator==(const Shape&) const = default;
};

struct Node {
  Node(const Field& field, std::pmr::memory_resource* r) : field(field), shape(r), children(r) {
    for (const auto& child : field.type.fields()) children.emplace_back(child, r);
  }
  const Field& field;
  Shape shape;
  bool initialized = false;
  std::pmr::vector<Node> children;
  Column values;

  Column Finish(const std::shared_ptr<QueryBudget>& budget, uint64_t rows) {
    if (!field.type.is_nested()) return std::move(values);
    if (shape.valid.size() != rows) Invalid("Parquet nested child length disagrees");
    if (std::ranges::find(shape.valid, 0) != shape.valid.end()) {
      auto bitmap = MutableBuffer::Allocate(budget, (rows + 7) / 8);
      std::memset(bitmap.data(), 0, bitmap.size());
      for (size_t i = 0; i < rows; ++i)
        bits::SetBitTo(reinterpret_cast<uint8_t*>(bitmap.data()), i, shape.valid[i]);
      values.validity = std::move(bitmap).Freeze();
    }
    auto child_rows = rows;
    if (field.type.has_list_offsets()) {
      values.offset_width = field.type.offset_width();
      auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, values.offset_width));
      std::memset(offsets.data(), 0, values.offset_width);
      child_rows = rows ? shape.ends.back() : 0;
      for (size_t i = 0; i < rows; ++i) {
        if (values.offset_width == 8) std::memcpy(offsets.data() + (i+1)*8, &shape.ends[i], 8);
        else {
          if (shape.ends[i] > INT32_MAX) Invalid("Parquet list exceeds 32-bit offsets");
          int32_t end = shape.ends[i];
          std::memcpy(offsets.data() + (i+1)*4, &end, 4);
        }
      }
      values.offsets = std::move(offsets).Freeze();
    }
    values.children = NestedColumns::Make(budget, field.type, child_rows, [&](size_t c) {
      return StoredField(field.type.fields()[c], children[c].Finish(budget, child_rows));
    });
    return std::move(values);
  }
};

struct LevelStep {
  Node& node;
  Shape shape;
  int16_t definition, repetition;
};
}

// A repeated element adds one definition and one repetition level. Each
// leaf independently describes its ancestors. Siblings must agree on the
// validity and element counts of every shared ancestor, even across pages.
struct NestedReader::Assembly {
  Assembly(BudgetResource& resource, std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder, const Field& field, int64_t rows,
           std::span<const NestedLeaf> leaves, std::vector<ColumnRange> ranges, int64_t footer, std::string_view file)
      : budget(std::move(budget)), resource(resource), decoder(decoder), rows(rows), footer(footer), file(file),
        leaves(leaves), ranges(std::move(ranges)), root(field, &resource), steps(&resource), scratch(&resource),
        selected(&resource), parts(&resource) {}
  std::shared_ptr<QueryBudget> budget;
  BudgetResource& resource;
  ZstdDecoder& decoder;
  int64_t rows, footer;
  std::string_view file;
  std::span<const NestedLeaf> leaves;
  std::vector<ColumnRange> ranges;
  Node root;
  std::pmr::vector<LevelStep> steps;
  std::pmr::vector<int16_t> scratch;
  struct Part { Column column; size_t end; };
  std::pmr::vector<uint32_t> selected;
  std::pmr::vector<Part> parts;
  std::optional<ColumnReader> reader;
  std::optional<PageLevels> levels;
  size_t leaf = 0;
  int64_t events = 0;
  int previous_definition = -1;
  bool computing = true;

  void Begin(PageInput& input) {
    const auto& path = leaves[leaf].path;
    const auto& range = ranges[leaf];
    if (range.values < rows || (!path.repetition && range.values != rows))
      Invalid("Parquet leaf count disagrees with row group");
    range.Validate(range.values, footer);
    input = PageInput(budget, range.offset, range.length);
    levels.emplace(&resource, path);
    reader.emplace(budget, decoder, path.type, path.definition != 0, range.values,
                   range.codec, leaves[leaf].encoding);
    reader->SetPageLevels(*levels);
    reader->SetSource(root.field.name, file);
    Node* node = &root;
    int16_t def = 0, rep = 0;
    for (size_t i = 0;; ++i) {
      def += node->field.nullable;
      steps.push_back({*node, Shape(&resource), def, rep});
      if (i == path.children.size()) break;
      if (node->field.type.has_list_offsets()) { ++def; ++rep; }
      node = &node->children[path.children[i]];
    }
  }

  void Append(int def, int rep, uint32_t row) {
    if (!events && rep) Invalid("first Parquet leaf event continues a previous row");
    for (auto& step : steps) {
      const auto& type = step.node.field.type;
      const bool valid = def >= step.definition;
      if (rep <= step.repetition) {
        if (!type.is_nested()) {
          selected.push_back(row);
          break;
        }
        step.shape.valid.push_back(valid);
        if (type.has_list_offsets())
          step.shape.ends.push_back(step.shape.ends.empty() ? 0 : step.shape.ends.back());
      }
      if (type.has_list_offsets()) {
        const int element = step.definition + 1;
        if (rep > step.repetition && (def < element || previous_definition < element))
          Invalid("Parquet repetition continues an absent element");
        if (def < element) break;
        if (rep <= step.repetition + 1) ++step.shape.ends.back();
      }
    }
    previous_definition = def;
    ++events;
  }

  void SavePage(Column values, uint32_t rows) {
    if (selected.empty()) return;
    const auto& field = steps.back().node.field;
    if (selected.size() != rows) {
      if (selected.back() - selected.front() == selected.size() - 1) values.offset += selected.front();
      else values = GatherColumn(budget, field, values, selected);
    }
    parts.push_back({std::move(values), (parts.empty() ? 0 : parts.back().end) + selected.size()});
    selected.clear();
  }

  void FinishLeaf() {
    for (auto& step : steps) {
      auto& node = step.node;
      if (!node.field.type.is_nested()) {
        if (parts.size() == 1 && !parts.front().column.value_width) node.values = std::move(parts.front().column);
        else {
          size_t p = 0;
          node.values = PackCells(budget, node.field.type, parts.empty() ? 0 : parts.back().end, [&](size_t row) {
            while (p && row < parts[p-1].end) --p;
            while (row >= parts[p].end) ++p;
            return CellAt(node.field.type, parts[p].column, row - (p ? parts[p-1].end : 0));
          });
        }
      } else if (!node.initialized) {
        node.shape = std::move(step.shape);
        node.initialized = true;
      } else if (node.shape != step.shape) Invalid("Parquet sibling levels disagree");
    }
    steps.clear();
    parts.clear();
    reader.reset();
    levels.reset();
    ++leaf;
    previous_definition = -1;
    events = 0;
  }
};

NestedReader::NestedReader(std::shared_ptr<QueryBudget> budget, ZstdDecoder& decoder, const Field& field,
                           int64_t rows, std::span<const NestedLeaf> leaves,
                           std::vector<ColumnRange> ranges, int64_t footer, std::string_view file)
    : resource_(budget),
      assembly_(std::allocate_shared<Assembly>(std::pmr::polymorphic_allocator<Assembly>(&resource_),
          resource_, std::move(budget), decoder, field, rows, leaves, std::move(ranges), footer, file)) {}
NestedReader::~NestedReader() = default;
bool NestedReader::owns_decoder() const {
  return assembly_ && assembly_->reader && assembly_->reader->owns_decoder();
}

bool NestedReader::computing() const { return assembly_ && assembly_->computing; }

bool NestedReader::Prepare(PageInput& input, size_t& quantum) {
  if (!assembly_) return true;
  auto& a = *assembly_;
  if (!a.reader) a.Begin(input);
  const auto expected = a.ranges[a.leaf].values;
  if (a.events < expected) {
    if (!a.reader->Prepare(input, quantum)) {
      a.computing = a.reader->decoding();
      return false;
    }
    const auto n = a.reader->BatchSize();
    const auto first = a.levels->definitions.size() - a.reader->PageRowsLeft();
    auto values = a.reader->Read(n, a.scratch);
    for (size_t i = 0; i < n; ++i)
      a.Append(a.levels->definitions[first+i], a.levels->repetitions[first+i], i);
    a.SavePage(std::move(values), n);
  }
  if (a.events == expected) {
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
