// SPDX-License-Identifier: MIT
#pragma once
// Shared helpers for the Vortex tests: temporary directories, generated
// inputs, and an engine-side comparison that does not use Vortex code.
#include <cstring>
#include <filesystem>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "utf8.h"

namespace vortex_test {
using namespace quixote;

class TempDir {
 public:
  TempDir() {
    std::random_device device;
    path_ = std::filesystem::temp_directory_path() /
            ("quixote-vortex-" + std::to_string(device()) + "-" + std::to_string(device()));
    std::filesystem::create_directories(path_);
  }
  ~TempDir() {
    std::error_code ignored;
    std::filesystem::remove_all(path_, ignored);
  }
  TempDir(const TempDir&) = delete;
  TempDir& operator=(const TempDir&) = delete;
  std::string File(const std::string& name) const { return (path_ / name).string(); }
  const std::filesystem::path& path() const { return path_; }

 private:
  std::filesystem::path path_;
};

// Rows 0..rows-1 in one int64 column named "id".
inline Query Ids(const Session& session, int64_t rows, int64_t first = 0) {
  std::vector<Cell> ids;
  ids.reserve(rows);
  for (int64_t i = 0; i < rows; ++i) ids.push_back(first + i);
  Schema schema{{{"id", Type::Int64, false, {}}}, {}};
  return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {ids})}));
}

// A column that is null on every tenth row (id % 10 == 0).
inline Expr NullEveryTenth(Expr value, Type type) {
  return IfElse(Col("id").Modulo(Lit(int64_t{10})).Equal(Lit(int64_t{0})), LitNull(type), std::move(value));
}

// Date32 day `value` (the engine casts to dates only through Date64 milliseconds).
inline Expr Day(Expr value) {
  return value.Multiply(Lit(int64_t{86400000})).Cast(Type::Date64()).Cast(Type::Date32);
}

// Binary values that cycle through three byte strings, including an embedded zero.
inline Expr Bytes(Expr value) {
  const auto three = value.Modulo(Lit(int64_t{3}));
  return IfElse(three.Equal(Lit(int64_t{0})), LitBinary(std::string_view("\x00\x01", 2)),
                IfElse(three.Equal(Lit(int64_t{1})), LitBinary("abc"), LitBinary("")));
}

inline uint64_t CountRows(const Query& query) {
  const auto table = query.Select({quixote::CountRows().Alias("n")}).Collect();
  CHECK(table.num_rows() == 1);
  int64_t n;
  std::memcpy(&n, detail::Columns(table.batches()[0])[0].values.data(), 8);
  return static_cast<uint64_t>(n);
}

// Same multiset of rows, compared by the engine's EXCEPT ALL (nulls equal).
inline bool SameRows(const Query& left, const Query& right) {
  return CountRows(left) == CountRows(right) && CountRows(left.Except(right, true)) == 0 &&
         CountRows(right.Except(left, true)) == 0;
}

inline bool IsValid(const detail::Column& data, uint64_t index) {
  return !data.validity.size() ||
         (std::to_integer<unsigned>(data.validity.data()[index / 8]) & (1U << (index % 8))) != 0;
}

// int64 column values in table order.
inline std::vector<Cell> Int64s(const Table& table, std::size_t column) {
  CHECK(table.schema().fields[column].type == Type::Int64);
  std::vector<Cell> out;
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      const auto i = data.offset + r;
      if (!IsValid(data, i)) {
        out.push_back(std::nullopt);
        continue;
      }
      int64_t value;
      std::memcpy(&value, data.values.data() + i * 8, 8);
      out.push_back(value);
    }
  }
  return out;
}

inline std::vector<std::optional<std::string>> Strings(const Table& table, std::size_t column) {
  std::vector<std::optional<std::string>> out;
  for (const auto& batch : table.batches()) {
    const auto& data = detail::Columns(batch)[column];
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      auto value = detail::StringAt(data, r);
      if (value) out.emplace_back(std::string(*value));
      else out.push_back(std::nullopt);
    }
  }
  return out;
}

template <class Fn>
void ExpectThrows(Fn&& fn, ErrorCode expected, std::string_view substring = "") {
  try {
    fn();
  } catch (const EngineError& error) {
    if (error.code() != expected || std::string_view(error.what()).find(substring) == std::string_view::npos)
      throw std::runtime_error("unexpected error (" + std::to_string(int(error.code())) + "): " + error.what());
    return;
  }
  throw std::runtime_error("expected an EngineError containing '" + std::string(substring) + "'");
}
}  // namespace vortex_test
