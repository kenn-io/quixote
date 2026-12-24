// SPDX-License-Identifier: MIT
#pragma once
#include "quixote/batch.h"
#include "quixote/error.h"

namespace quixote::detail {
// Child indexes follow the Arrow layout, including the entries struct of a map.
struct ParquetLeaf {
  size_t root;
  std::vector<size_t> children;
  std::vector<std::string> path;  // Only a writer needs it.
  Type type;
  int16_t definition, repetition;
};

struct ParquetNode {
  Field field;
  bool repeated;
  int children;
};

// How far the schema of a new file may grow. Types share their children by reference, so a short COPY can describe far more
// leaves than it holds, each with a copy of every name above it. No real schema comes near these limits: 100,000
// columns take about 8 MiB for their paths.
struct ParquetSchemaLimits {
  size_t nodes = 1u << 20;
  size_t path_bytes = 64u << 20;  // With the string objects.
};

struct ParquetSchema {
  // The paths are for the footer of a new file. A reader leaves them out: a name of 1 MiB above 10,000 leaves
  // would take 10 GiB, and none of it counts toward a memory limit. Nor does it need a limit, because its footer
  // has already named every node.
  enum class Paths { None, Copy };
  explicit ParquetSchema(const Schema& schema, Paths paths = Paths::Copy, ParquetSchemaLimits limits = {})
      : paths_(paths), limits_(limits) {
    for (size_t i = 0; i < schema.fields.size(); ++i) {
      ParquetLeaf leaf{i};
      Visit(schema.fields[i], leaf, false);
    }
  }
  std::vector<ParquetLeaf> leaves;
  std::vector<ParquetNode> nodes;
 private:
  [[noreturn]] static void TooLarge() { throw EngineError(ErrorCode::ResourceLimit, "Parquet schema is too large"); }
  void Append(ParquetLeaf& leaf, const std::string& name) const {
    if (paths_ == Paths::Copy) leaf.path.push_back(name);
  }

  Paths paths_;
  ParquetSchemaLimits limits_;
  size_t path_bytes_ = 0;
  void Visit(const Field& field, ParquetLeaf leaf, bool repeated) {
    const auto& type = field.type;
    leaf.definition += field.nullable || repeated;
    leaf.repetition += repeated;
    Append(leaf, field.name);
    if (paths_ == Paths::Copy && nodes.size() >= limits_.nodes) TooLarge();
    nodes.push_back({field, repeated, static_cast<int>(type.fields().size())});
    if (!type.is_nested()) {
      for (const auto& part : leaf.path) path_bytes_ += sizeof(part) + part.size();
      if (path_bytes_ > limits_.path_bytes) TooLarge();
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
        Append(leaf, "list");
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
