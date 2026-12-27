// SPDX-License-Identifier: MIT
// What a library that reads files into Arrow hands to the engine.
#pragma once
#include <optional>
#include <string>
#include <vector>

#include "quixote/batch.h"
#include "quixote/c_abi.h"
#include "quixote/error.h"

namespace quixote::detail::interop {
// A column of a file. One that the engine cannot represent keeps its error until it is selected.
struct FileColumn {
  std::string name;
  std::optional<Field> field;
  ErrorCode code = ErrorCode::NotImplemented;
  std::string error;
};
// Converts each field of a struct on its own, so that the error of one names it and leaves the others alone. `file` says
// in the error which file it is, such as "Vortex file 'x.vortex'".
std::vector<FileColumn> ReadFileColumns(const ArrowSchema& columns, const std::string& file);
// Takes over a struct array as a batch. Conversions, for example of views, may take up to `max_converted_bytes`. The
// buffers that they replace are released at once, because the caller charges only those of the batch.
Batch ReadFileBatch(const ArrowSchema& schema, ArrowArray& array, uint64_t max_converted_bytes = UINT64_MAX);
}  // namespace quixote::detail::interop
