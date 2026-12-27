// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "interchange/file_columns.h"
#include "lance/library.h"

namespace quixote::detail::lance {
// One version of a table. Its rows are numbered in order, without the deleted ones, so nothing else has to know of them.
class Table {
 public:
  static std::shared_ptr<const Table> Open(const std::string& path, std::optional<uint64_t> version, uint64_t cache_bytes);
  Table(const Table&) = delete;
  Table& operator=(const Table&) = delete;
  ~Table();
  const std::string& path() const { return path_; }
  const std::vector<interop::FileColumn>& columns() const { return columns_; }
  // The place of a column. Throws for one that is unknown or that Quixote cannot read, and names it.
  uint32_t Find(const std::string& name) const;
  uint64_t rows() const { return starts_.back(); }
  // The end of the fragment that has this row. A reader takes ranges only within one.
  uint64_t FragmentEnd(uint64_t row) const;
  uint64_t cached_bytes() const;

 private:
  friend class Reader;
  Table(const Library& library, std::string path) : library_(library), path_(std::move(path)) {}
  const Library& library_;  // Loading it takes a lock.
  std::string path_;
  qxl_table* table_ = nullptr;
  std::vector<interop::FileColumn> columns_;
  std::span<const uint64_t> starts_;
};

// Reads some columns of a table on the thread that calls it. For one thread at a time.
class Reader {
 public:
  // `columns` are places in Table::columns(), and there has to be one.
  Reader(std::shared_ptr<const Table> table, std::span<const uint32_t> columns);
  Reader(const Reader&) = delete;
  Reader& operator=(const Reader&) = delete;
  ~Reader();
  // What Next returns from now on: the rows [begin, end) of one fragment, or the rows of these increasing numbers.
  void Start(uint64_t begin, uint64_t end, uint32_t batch_rows);
  void Start(std::span<const uint64_t> rows);
  // Nothing after the last row. The batch borrows the buffers of Lance.
  std::optional<Batch> Next(uint64_t max_converted_bytes);

 private:
  std::shared_ptr<const Table> table_;
  qxl_reader* reader_ = nullptr;
  // The fields of `columns`, borrowed from the schema of the table.
  ArrowSchema all_{}, schema_{};
  std::vector<ArrowSchema*> fields_;
};
}  // namespace quixote::detail::lance
