// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <memory_resource>
#include "quixote/parquet.h"
#include "sink.h"
#include "write_file.h"

namespace quixote::detail::parquet_write {
// How many bytes of texts or list values a page has at most, if the rows of a row group are about equally long. A page is in memory
// as a whole, for the writer and for each reader, and cannot be larger than 2 GiB. Tests set a small one.
std::atomic<uint64_t>& PageBytes();
// Fills `info`, if there is one, before it finishes the file. A test can change the budget with `before_step`, which is called
// before each step of the query, and count or intercept writer allocations with `upstream`.
SinkExecution StartWrite(const Query&, std::shared_ptr<WriteFile>, ParquetWriteOptions, ExecutionOptions,
                         std::shared_ptr<ParquetFileInfo> info = nullptr, std::function<void(QueryBudget&)> before_step = {},
                         std::shared_ptr<std::pmr::memory_resource> upstream = nullptr);
}  // namespace quixote::detail::parquet_write
