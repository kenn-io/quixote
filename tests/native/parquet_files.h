// SPDX-License-Identifier: MIT
#pragma once
// Helpers of the tests that scan a list of Parquet files.
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "decimal.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "test_platform.h"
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
inline void Save(const std::filesystem::path& path, std::span<const std::byte> bytes) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
  out.close();
  CHECK(out);
}
// A directory that is removed at the end.
struct Directory {
  ~Directory() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-files");
};
inline ParquetFile InMemory(const std::shared_ptr<const Bytes>& bytes, std::string name = {}) {
  return {.file = MemoryFile(*bytes, bytes, std::move(name))};
}

// A file that the application reads. The test can look at each read before it gets its bytes, wait there, or throw.
class Remote : public RandomAccessFile {
 public:
  using Look = std::function<void(const CancelToken&)>;
  explicit Remote(std::shared_ptr<const Bytes> bytes, Look look = [](const CancelToken&) {}, std::string name = "object 7")
      : bytes_(std::move(bytes)), look_(std::move(look)), name_(std::move(name)) {}
  uint64_t size() const override { return bytes_->size(); }
  std::string name() const override { return name_; }
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
    CHECK(!to.empty() && offset <= bytes_->size() && to.size() <= bytes_->size() - offset);
    look_(cancel);
    std::memcpy(to.data(), bytes_->data() + offset, to.size());
    return to.size();
  }

 private:
  const std::shared_ptr<const Bytes> bytes_;
  const Look look_;
  const std::string name_;
};

inline std::string Digits(detail::Int128 value) {
  std::string out;
  for (auto rest = value < 0 ? -static_cast<unsigned __int128>(value) : static_cast<unsigned __int128>(value); rest || out.empty(); rest /= 10)
    out.insert(out.begin(), static_cast<char>('0' + static_cast<int>(rest % 10)));
  return value < 0 ? "-" + out : out;
}

inline std::string Hex(const std::string& bytes) {
  std::string out;
  for (const char byte : bytes)
    for (const int half : {byte >> 4 & 15, byte & 15}) out += "0123456789abcdef"[half];
  return out;
}
inline std::string UuidText(const std::string& bytes) {
  auto out = Hex(bytes);
  for (const size_t at : {20, 16, 12, 8}) out.insert(at, "-");
  return out;
}

// The rows as text. Columns are BIGINT, DOUBLE, BOOLEAN, texts or their bytes, or DECIMAL without its point.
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
        } else if (type.has_byte_offsets()) {
          row += *detail::StringAt(column, r);
        } else if (type == Type::Boolean) {
          row += std::to_integer<unsigned>(column.values.data()[at / 8]) >> (at % 8) & 1 ? "true" : "false";
        } else if (type.id() == TypeId::Decimal128) {
          detail::Int128 value;
          std::memcpy(&value, column.values.data() + 16 * at, 16);
          row += Digits(value);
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
