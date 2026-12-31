// SPDX-License-Identifier: MIT
#pragma once
#include "quixote/batch.h"
#include <string_view>

namespace quixote::detail {
// Parquet BYTE_ARRAY has no offset width, and Parquet has no type for a length of time. The Arrow IPC schema in the footer
// can restore wide offsets and a Duration for matching physical fields.
std::string EncodeArrowSchema(const Schema&);
struct ArrowFieldHint {
  std::string name;
  std::optional<TypeId> kind;
  bool sorted = false;
  TimeUnit unit = TimeUnit::Micro;  // of a Duration
  std::vector<ArrowFieldHint> children;
  const ArrowFieldHint* Child(size_t index) const {
    return index < children.size() ? &children[index] : nullptr;
  }
};
// Fails if the names of all fields together are longer than `max_name_bytes`, which no real schema comes near.
std::vector<ArrowFieldHint> ReadArrowHints(std::string_view encoded, size_t max_name_bytes = 64 << 20);
}
