// SPDX-License-Identifier: MIT
#pragma once
#include <string>
#include <string_view>
#include <vector>
#include "quixote/batch.h"
#include "quixote/error.h"

namespace quixote::detail {
// Child indexes follow the Arrow layout, including the entries struct of a map.
struct ParquetLeaf {
  size_t root;
  std::vector<size_t> children;
  std::vector<std::string> path;  // Only for a writer.
  Type type;
  int16_t definition, repetition;
};

// An entry of the schema in the footer of a new file. Its field has no metadata.
struct ParquetNode {
  Field field;
  bool repeated;
  int children;
};

// How far the schema of a new file may grow. Types share their children by reference, so a short COPY can
// describe far more leaves than it holds, each with a copy of every name above it. No real schema comes near
// these limits: the names of 100,000 columns take about 12 MiB.
struct ParquetSchemaLimits {
  size_t nodes = 1u << 20;
  size_t name_bytes = 64u << 20;  // In the paths of the leaves, with the string objects, and in the Arrow schema.
};

struct ParquetSchema {
  // A reader needs neither names nor nodes. A name of 1 MiB above 10,000 leaves would take 10 GiB, and none of it
  // counts toward a memory limit. It has no limit either, because the footer has already named every leaf.
  enum class Use { Read, Write };
  explicit ParquetSchema(const Schema& schema, Use use = Use::Write, ParquetSchemaLimits limits = {})
      : writes_(use == Use::Write), limits_(limits) {
    for (size_t i = 0; i < schema.fields.size(); ++i) Visit(schema.fields[i], schema.fields[i].name, ParquetLeaf{i}, false);
  }
  std::vector<ParquetLeaf> leaves;
  std::vector<ParquetNode> nodes;
 private:
  bool writes_;
  ParquetSchemaLimits limits_;
  size_t name_bytes_ = 0;

  [[noreturn]] static void TooLarge() { throw EngineError(ErrorCode::ResourceLimit, "Parquet schema is too large"); }
  void Count(size_t bytes) {
    if ((name_bytes_ += bytes) > limits_.name_bytes) TooLarge();
  }
  void Append(ParquetLeaf& leaf, std::string_view name, Type type, bool nullable, bool repeated, size_t children) {
    if (!writes_) return;
    if (nodes.size() >= limits_.nodes) TooLarge();
    leaf.path.emplace_back(name);
    nodes.push_back({{std::string(name), std::move(type), nullable, {}}, repeated, static_cast<int>(children)});
  }
  // `name` is that in the file. Parquet has its own names for the parts of a list or a map.
  void Visit(const Field& field, std::string_view name, ParquetLeaf leaf, bool repeated) {
    const auto& type = field.type;
    leaf.definition += field.nullable || repeated;
    leaf.repetition += repeated;
    if (writes_) Count(field.name.size());
    Append(leaf, name, type, field.nullable, repeated, type.fields().size());
    if (!type.is_nested()) {
      if (writes_) for (const auto& part : leaf.path) Count(sizeof(part) + part.size());
      // The writer encodes timestamps as microseconds (naive or UTC); refuse other
      // temporal layouts rather than write values with the wrong meaning.
      if ((type.id() == TypeId::Timestamp &&
           (type.unit() != TimeUnit::Micro || !(type.timezone().empty() || type.timezone() == "UTC"))) ||
          type.is_time())
        throw EngineError(ErrorCode::NotImplemented, "Parquet output does not support " + type.ToString() +
                                                         " (column " + std::string(name) + ")");
      leaf.type = type;
      leaves.push_back(std::move(leaf));
    } else if (type.has_list_offsets()) {
      leaf.children.push_back(0);
      if (type.id() == TypeId::kMap) {
        Visit(type.fields().front(), "key_value", std::move(leaf), true);
      } else {
        Append(leaf, "list", Type::Int64, false, true, 1);
        ++leaf.definition;
        ++leaf.repetition;
        Visit(type.value_field(), "element", std::move(leaf), false);
      }
    } else {
      for (size_t i = 0; i < type.fields().size(); ++i) {
        auto child = leaf;
        child.children.push_back(i);
        const auto& part = type.fields()[i];
        Visit(part, repeated ? std::string_view(i == 0 ? "key" : "value") : part.name, std::move(child), false);
      }
    }
  }
};
}
