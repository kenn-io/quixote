// SPDX-License-Identifier: MIT
#pragma once
// Compares the scan of a table whose files are from different times with that of the same table in one file.
#include <algorithm>
#include <cstddef>
#include <exception>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "parquet/file.h"
#include "parquet/table_columns.h"
#include "parquet_files.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "test_platform.h"

namespace quixote::test {
struct Folder {
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-files");
  int files = 0;
  ~Folder() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  std::string Write(Session& session, const std::string& sql, ParquetWriteOptions options = {.row_group_rows = 1000, .page_rows = 150}) {
    const auto path = (dir / ("f" + std::to_string(files++) + ".parquet")).string();
    WriteParquet(session.Sql(sql), path, options);
    return path;
  }
};
inline bool Has(std::string_view text, std::string_view part) { return text.find(part) != std::string_view::npos; }

inline std::vector<std::string> Ask(Session& session, const std::string& sql) {
  try { return Rows(session.Sql(sql).Collect()); }
  catch (const std::exception& error) { throw std::runtime_error(sql + ": " + error.what()); }
}

// A scan whose row groups are divided into parts of 170 rows if there are enough threads.
inline Query InParts(Session& session, const std::vector<ParquetFile>& files, const ParquetScanOptions& options) {
  using namespace detail;
  std::vector<parquet_scan::ScanFile> inputs;
  for (const auto& file : files) inputs.push_back({.path = file.path, .hidden = file.hidden, .values = file.values});
  const parquet_scan::TableColumns table(options);
  return QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
      inputs, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, 170, {}, &table)));
}

// How many of the queries, which read `t`, give something else for the files than for `whole`. Prints each. Asks
// them once of a scan as an application makes it, and once of one in small parts.
inline int CountDifferences(Session& session, std::span<const char* const> queries, const Query& whole,
                            const std::vector<ParquetFile>& files, const std::vector<ParquetColumn>& columns) {
  std::vector<std::vector<std::string>> want;
  session.RegisterQuery("t", whole);
  for (const auto* sql : queries) want.push_back(Ask(session, sql));
  int differences = 0;
  for (const auto& scan : {ScanParquet(session, files, {.columns = columns}), InParts(session, files, {.columns = columns})}) {
    CHECK(scan.schema().fields.size() == columns.size());
    session.RegisterQuery("t", scan);
    for (size_t q = 0; q < queries.size(); ++q) {
      const auto got = Ask(session, queries[q]);
      if (got == want[q]) continue;
      ++differences;
      const auto at = std::ranges::mismatch(got, want[q]);
      std::cerr << queries[q] << (files.front().hidden.empty() ? "" : " (hidden)") << ": " << got.size() << " rows, "
                << (at.in1 == got.end() ? "end" : *at.in1) << " instead of " << want[q].size() << " rows, "
                << (at.in2 == want[q].end() ? "end" : *at.in2) << '\n';
    }
  }
  return differences;
}
}  // namespace quixote::test
