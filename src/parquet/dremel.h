// SPDX-License-Identifier: MIT
#pragma once
#include "quixote/batch.h"
#include "quixote/error.h"

namespace quixote::detail {
// Child indexes follow the Arrow layout, including the entries struct of a map.
struct ParquetLeaf {
  size_t root;
  std::vector<size_t> children;
  std::vector<std::string> path;
  Type type;
  int16_t definition, repetition;
};

struct ParquetNode {
  Field field;
  bool repeated;
  int children;
};

struct ParquetSchema {
  explicit ParquetSchema(const Schema& schema) {
    for (size_t i = 0; i < schema.fields.size(); ++i) {
      ParquetLeaf leaf{i};
      Visit(schema.fields[i], leaf, false);
    }
  }
  std::vector<ParquetLeaf> leaves;
  std::vector<ParquetNode> nodes;
 private:
  // A schema shares its nested types by reference and limits only their depth,
  // so a small footer or a short COPY type can describe a schema with far more
  // leaves than the input, each leaf holding a copy of every ancestor name.
  // Stop expanding once the materialized schema would be far larger than any
  // real Parquet schema, rather than exhausting memory that no budget counts.
  static constexpr size_t kMaxNodes = 1u << 20;
  static constexpr size_t kMaxPathBytes = 256u << 20;
  size_t path_bytes_ = 0;
  void Visit(const Field& field, ParquetLeaf leaf, bool repeated) {
    const auto& type = field.type;
    leaf.definition += field.nullable || repeated;
    leaf.repetition += repeated;
    leaf.path.push_back(field.name);
    if (nodes.size() >= kMaxNodes)
      throw EngineError(ErrorCode::ResourceLimit, "Parquet schema is too large");
    nodes.push_back({field, repeated, static_cast<int>(type.fields().size())});
    if (!type.is_nested()) {
      for (const auto& part : leaf.path) path_bytes_ += part.size();
      if (path_bytes_ > kMaxPathBytes)
        throw EngineError(ErrorCode::ResourceLimit, "Parquet schema is too large");
      // The writer encodes timestamps as microseconds (naive or UTC); refuse other
      // temporal layouts rather than write values with the wrong meaning.
      if ((type.id() == TypeId::Timestamp &&
           (type.unit() != TimeUnit::Micro || !(type.timezone().empty() || type.timezone() == "UTC"))) ||
          type.is_time())
        throw EngineError(ErrorCode::NotImplemented, "Parquet output does not support " + type.ToString() +
                                                         " (column " + field.name + ")");
      leaf.type = type;
      leaves.push_back(std::move(leaf));
    } else if (type.has_list_offsets()) {
      leaf.children.push_back(0);
      if (type.id() == TypeId::kMap) {
        auto entries = type.fields().front();
        entries.name = "key_value";
        Visit(entries, std::move(leaf), true);
      } else {
        nodes.push_back({{"list", Type::Int64, false}, true, 1});
        leaf.path.push_back("list");
        ++leaf.definition;
        ++leaf.repetition;
        auto element = type.value_field();
        element.name = "element";
        Visit(element, std::move(leaf), false);
      }
    } else {
      for (size_t i = 0; i < type.fields().size(); ++i) {
        auto child = leaf;
        child.children.push_back(i);
        auto field = type.fields()[i];
        if (repeated) field.name = i == 0 ? "key" : "value";
        Visit(field, std::move(child), false);
      }
    }
  }
};
}
