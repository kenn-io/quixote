// SPDX-License-Identifier: MIT
#pragma once
// Helpers of the tests that scan a list of Parquet files.
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "utf8.h"

namespace quixote::test {
using Bytes = std::vector<std::byte>;

inline std::shared_ptr<const Bytes> Load(const std::filesystem::path& path) {
  std::ifstream in(path, std::ios::binary);
  const std::string text(std::istreambuf_iterator<char>(in), {});
  auto bytes = std::make_shared<Bytes>(text.size());
  std::memcpy(bytes->data(), text.data(), text.size());
  return bytes;
}
inline ParquetFile InMemory(const std::shared_ptr<const Bytes>& bytes, std::string name = {}) {
  return {.file = MemoryFile(*bytes, bytes, std::move(name))};
}

// The rows as text. Columns are BIGINT, DOUBLE or VARCHAR.
inline std::vector<std::string> Rows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches()) {
    const auto columns = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      std::string row;
      for (size_t c = 0; c < columns.size(); ++c) {
        const auto& column = columns[c];
        const auto& type = batch.schema().fields[c].type;
        const auto at = column.offset + r;
        row += c ? "|" : "";
        if (column.validity.size() && !(std::to_integer<unsigned>(column.validity.data()[at / 8]) >> (at % 8) & 1)) {
          row += "null";
        } else if (type == Type::Utf8) {
          row += *detail::StringAt(column, r);
        } else {
          CHECK(type == Type::Int64 || type == Type::Float64);
          int64_t bits;
          std::memcpy(&bits, column.values.data() + 8 * at, 8);
          row += type == Type::Int64 ? std::to_string(bits) : std::to_string(std::bit_cast<double>(bits));
        }
      }
      rows.push_back(std::move(row));
    }
  }
  return rows;
}

template <class F>
std::string Fails(ErrorCode code, F run) {
  try { run(); }
  catch (const EngineError& error) {
    CHECK(error.code() == code);
    return error.what();
  }
  throw std::runtime_error("expected an error");
}
}  // namespace quixote::test
