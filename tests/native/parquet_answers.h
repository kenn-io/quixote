// SPDX-License-Identifier: MIT
#pragma once
// Runs queries over files and over the same rows in memory, which SQL makes without any file.
#include <algorithm>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "parquet/file.h"
#include "parquet_pages.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"

namespace quixote::test {
using Lines = std::vector<std::string>;

// The types and then the rows, with the bytes of all that is no text.
inline Lines Exact(const Table& table) {
  Lines out(1);
  for (const auto& field : table.schema().fields) out[0] += field.name + " " + field.type.ToString() + "|";
  for (const auto& batch : table.batches()) {
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      auto& line = out.emplace_back();
      for (size_t c = 0; c < batch.schema().fields.size(); ++c) {
        const auto& column = detail::Columns(batch)[c];
        const auto& type = batch.schema().fields[c].type;
        const auto at = column.offset + r;
        const auto bit = [&](const detail::Buffer& bits) { return std::to_integer<unsigned>(bits.data()[at / 8]) >> (at % 8) & 1; };
        if (column.validity.size() && !bit(column.validity)) line += "null";
        else if (type.has_byte_offsets()) line += "'" + std::string(*detail::StringAt(column, r)) + "'";
        else if (type == Type::Boolean) line += std::to_string(bit(column.values));
        else
          for (size_t width = detail::ValueBitWidth(type) / 8, i = width; i-- > 0;) {
            char hex[3];
            std::snprintf(hex, sizeof(hex), "%02x", std::to_integer<unsigned>(column.values.data()[at * width + i]));
            line += hex;
          }
        line += "|";
      }
    }
  }
  return out;
}

inline std::string With(std::string query, const std::string& table) {
  for (size_t at; (at = query.find("{}")) != query.npos;) query.replace(at, 2, table);
  return query;
}

// Queries with {} in the place of the table, and their answers over the rows in memory.
struct Answers {
  Answers(const Table& rows, Lines all, const std::string& table = "rows") : queries(std::move(all)) {
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    session.RegisterTable("rows", rows);
    for (const auto& query : queries) expected.push_back(Exact(session.Sql(With(query, table)).Collect()));
  }
  void Check(const std::string& name, const std::vector<std::shared_ptr<const Bytes>>& files, size_t threads) const {
    Session session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 2}));
    std::vector<ParquetFile> scanned;
    for (const auto& file : files) scanned.push_back(InMemory(file, name));
    session.RegisterQuery("t", ScanParquet(session, std::move(scanned)));
    for (size_t q = 0; q < queries.size(); ++q) {
      const auto got = Exact(session.Sql(With(queries[q], "t")).Collect({.max_contexts = threads}));
      if (got == expected[q]) continue;
      const auto at = static_cast<size_t>(std::ranges::mismatch(got, expected[q]).in1 - got.begin());
      std::fprintf(stderr, "%s, %zu threads: %s\n  %zu lines, and %zu expected. Line %zu is \"%s\" and not \"%s\"\n", name.c_str(), threads, queries[q].c_str(), got.size(),
                   expected[q].size(), at, at < got.size() ? got[at].c_str() : "", at < expected[q].size() ? expected[q][at].c_str() : "");
      CHECK(false);
    }
  }
  Lines queries;
  std::vector<Lines> expected;
};

using File = std::shared_ptr<const Bytes>;
// An answer, and what the scans of its query read.
struct Asked {
  Table table;
  uint64_t pages = 0, pages_skipped = 0, groups_skipped = 0, rows_in = 0, rows_out = 0;
};
inline Asked Ask(const Query& query, size_t threads = 4) {
  Asked out{query.Collect({.max_contexts = threads, .profile = true})};
  const auto profile = *out.table.profile();
  for (const auto& op : profile.operators)
    if (op.name == "ParquetScan")
      out.pages += op.pages_total, out.pages_skipped += op.pages_pruned, out.groups_skipped += op.row_groups_pruned, out.rows_in += op.rows_in, out.rows_out += op.rows_out;
  return out;
}
inline Asked Ask(const Session& session, const std::string& sql, size_t threads = 4) { return Ask(session.Sql(sql), threads); }
inline void SetFiles(Session& session, const std::string& name, const std::vector<File>& files) {
  std::vector<ParquetFile> scanned;
  for (const auto& file : files) scanned.push_back(InMemory(file, name));
  session.RegisterQuery(name, ScanParquet(session, std::move(scanned)));
}
inline Session MakeSession(size_t threads = 4) { return Session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 2})); }

inline Table Make(const std::string& sql) {
  Session session(MakeTestRuntime({.cpu_threads = 1}));
  return session.Sql(sql).Collect();
}

// As our own writer makes it, with an index of the pages.
inline std::shared_ptr<const Bytes> Indexed(const Table& rows, uint32_t group_rows, uint32_t page_rows) {
  Session session(MakeTestRuntime({.cpu_threads = 1, .io_threads = 1}));
  const auto folder = MakeTestDirectory("quixote-answers");
  WriteParquet(session.FromTable(rows), (folder / "t.parquet").string(), {.row_group_rows = group_rows, .page_rows = page_rows});
  auto bytes = Load(folder / "t.parquet");
  std::filesystem::remove_all(folder);
  return bytes;
}
// Files in a folder of their own, for a scan whose threads share a row group in parts of a few rows. An ordinary scan divides it
// from 65,536 rows on.
class ScannedInParts {
 public:
  ScannedInParts(Session& session, const std::vector<std::shared_ptr<const Bytes>>& files, uint32_t part_rows) : query_(Make(session, files, part_rows)) {}
  ~ScannedInParts() {
    std::error_code ignored;
    std::filesystem::remove_all(folder_, ignored);
  }
  ScannedInParts(const ScannedInParts&) = delete;
  ScannedInParts& operator=(const ScannedInParts&) = delete;
  const Query& query() const { return query_; }
  static bool Shared(const QueryProfile& profile) {
    return std::ranges::any_of(profile.spans, [](const auto& span) { return span.name == "ParquetScan.RowRange"; });
  }

 private:
  Query Make(Session& session, const std::vector<std::shared_ptr<const Bytes>>& files, uint32_t part_rows) {
    std::vector<detail::parquet_scan::ScanFile> inputs;
    for (const auto& file : files) {
      const auto path = (folder_ / (std::to_string(inputs.size()) + ".parquet")).string();
      std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(file->data()), static_cast<std::streamsize>(file->size()));
      inputs.push_back({.path = path, .file = {}});
    }
    return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(detail::parquet_scan::MakeScan(
        inputs, detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session)), {}, part_rows)));
  }
  const std::filesystem::path folder_ = MakeTestDirectory("quixote-parts");
  Query query_;
};
}  // namespace quixote::test
