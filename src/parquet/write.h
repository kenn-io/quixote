// SPDX-License-Identifier: MIT
#pragma once
#include "quixote/parquet.h"
#include "sink.h"
#include "write_file.h"

namespace quixote::detail::parquet_write {
// Fills `info`, if there is one, before it finishes the file.
SinkExecution StartWrite(const Query&, std::shared_ptr<WriteFile>, ParquetWriteOptions, ExecutionOptions,
                         std::shared_ptr<ParquetFileInfo> info = nullptr);
}  // namespace quixote::detail::parquet_write
