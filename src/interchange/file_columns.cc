// SPDX-License-Identifier: MIT
#include "interchange/file_columns.h"

#include "interchange/internal.h"

namespace quixote::detail::interop {
std::vector<FileColumn> ReadFileColumns(const ArrowSchema& arrow, const std::string& file) {
  std::vector<FileColumn> columns;
  for (int64_t i = 0; i < arrow.n_children; ++i) {
    ArrowSchema* child = arrow.children[i];
    FileColumn column{child->name ? child->name : ""};
    try {
      column.field = ReadColumn(child);
    } catch (const EngineError& e) {
      column.code = e.code();
      column.error = file + " column " + column.name + ": " + e.what();
    }
    columns.push_back(std::move(column));
  }
  return columns;
}

Batch ReadFileBatch(const ArrowSchema& schema, ArrowArray& array, uint64_t max_converted_bytes) {
  if (!NeedsNormalize(&schema)) return ReadArray(&schema, &array);
  Owned<ArrowSchema> normalized_schema;
  NormalizeSchema(&schema, &normalized_schema.value);
  ArrowArray normalized{};
  // Takes ownership of the array only on success.
  NormalizeArray(&schema, &normalized_schema.value, &array, &normalized, {.max_bytes = max_converted_bytes});
  // The scan holds the batch and charges its buffers. The views and
  // dictionaries of converted columns would otherwise stay alive uncharged.
  ReleaseConvertedSources(&normalized);
  try {
    return ReadArray(&normalized_schema.value, &normalized);
  } catch (...) {
    RestoreNormalized(&normalized, &array);
    throw;
  }
}
}  // namespace quixote::detail::interop
