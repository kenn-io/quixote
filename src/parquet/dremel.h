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
  explicit ParquetSchema(const Schema& schema, Use use = Use::Write, ParquetSchemaLimits limits = {}) {
    Walk walk{*this, use == Use::Write, limits};
    for (; walk.root < schema.fields.size(); ++walk.root) {
      const auto& field = schema.fields[walk.root];
      walk.Visit(field, field.name, 0, 0, false);
    }
  }
  std::vector<ParquetLeaf> leaves;
  std::vector<ParquetNode> nodes;
 private:
  // Not in the schema itself, which a writer keeps within the memory limit of its query.
  struct Walk {
    ParquetSchema& out;
    const bool writes;
    const ParquetSchemaLimits limits;
    size_t root = 0, name_bytes = 0;
    // From the root to the field at hand. Leaves copy them. The names belong to the schema.
    std::vector<std::string_view> path = {};
    std::vector<size_t> children = {};

    [[noreturn]] static void TooLarge() { throw EngineError(ErrorCode::ResourceLimit, "Parquet schema is too large"); }
    void Count(size_t bytes) {
      if ((name_bytes += bytes) > limits.name_bytes) TooLarge();
    }
    void AddNode(std::string_view name, const Type& type, bool nullable, bool repeated, size_t parts) {
      if (out.nodes.size() >= limits.nodes) TooLarge();
      out.nodes.push_back({{std::string(name), type, nullable, {}}, repeated, static_cast<int>(parts)});
    }
    // `name` is that in the file. Parquet has its own names for the parts of a list or a map.
    void Visit(const Field& field, std::string_view name, int16_t definition, int16_t repetition, bool repeated) {
      const auto& type = field.type;
      definition += field.nullable || repeated;
      repetition += repeated;
      path.push_back(name);
      if (writes) {
        Count(field.name.size());
        AddNode(name, type, field.nullable, repeated, type.fields().size());
      }
      if (!type.is_nested()) {
        // The writer encodes timestamps as microseconds (naive or UTC); refuse other
        // temporal layouts rather than write values with the wrong meaning.
        if (writes && ((type.id() == TypeId::Timestamp &&
                        (type.unit() != TimeUnit::Micro || !(type.timezone().empty() || type.timezone() == "UTC"))) ||
                       type.is_time()))
          throw EngineError(ErrorCode::NotImplemented, "Parquet output does not support " + type.ToString() +
                                                           " (column " + std::string(name) + ")");
        ParquetLeaf leaf{root, children, {}, type, definition, repetition};
        if (writes) {
          for (const auto part : path) Count(sizeof(std::string) + part.size());
          leaf.path.assign(path.begin(), path.end());
        }
        out.leaves.push_back(std::move(leaf));
      } else if (type.id() == TypeId::kMap) {
        Descend(0, type.fields().front(), "key_value", definition, repetition, true);
      } else if (type.has_list_offsets()) {
        if (writes) AddNode("list", Type::Int64, false, true, 1);
        path.push_back("list");
        Descend(0, type.value_field(), "element", definition + 1, repetition + 1, false);
        path.pop_back();
      } else {
        for (size_t i = 0; i < type.fields().size(); ++i) {
          const auto& part = type.fields()[i];
          Descend(i, part, repeated ? std::string_view(i == 0 ? "key" : "value") : part.name, definition, repetition, false);
        }
      }
      path.pop_back();
    }
    void Descend(size_t child, const Field& field, std::string_view name, int definition, int repetition, bool repeated) {
      children.push_back(child);
      Visit(field, name, static_cast<int16_t>(definition), static_cast<int16_t>(repetition), repeated);
      children.pop_back();
    }
  };
};
}
