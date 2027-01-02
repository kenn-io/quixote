// SPDX-License-Identifier: MIT
#pragma once
#include "quixote/parquet.h"

#include <algorithm>
#include <optional>
#include <string>
#include <string_view>

// What a Parquet file can be compressed with. The SQL parser needs this too, so that a wrong option of COPY is an error
// before a script runs. It has neither the Parquet component nor the library of Zstandard.
namespace quixote::detail {

struct ParquetCodecName {
  std::string_view name;
  ParquetCompression codec;
};
inline constexpr ParquetCodecName kParquetCodecs[]{
    {"zstd", ParquetCompression::Zstd},     {"uncompressed", ParquetCompression::Uncompressed},
    {"none", ParquetCompression::Uncompressed}, {"snappy", ParquetCompression::Snappy},
    {"lz4", ParquetCompression::Lz4Raw},    {"gzip", ParquetCompression::Gzip},
};

// The codec that COPY calls `name`, in lower case.
inline std::optional<ParquetCompression> ParquetCodec(std::string_view name) {
  const auto* found = std::ranges::find(kParquetCodecs, name, &ParquetCodecName::name);
  return found == std::end(kParquetCodecs) ? std::nullopt : std::optional(found->codec);
}

// Why the writer does not take a level with this codec, or nothing.
inline std::string WrongParquetLevel(ParquetCompression codec, int level) {
  constexpr int kHighest = 22;  // ZSTD_maxCLevel() of the library that we build with.
  if (codec != ParquetCompression::Zstd) return "only zstd has a compression level";
  if (level < 1 || level > kHighest) return "the compression level must be from 1 to " + std::to_string(kHighest);
  return {};
}

}  // namespace quixote::detail
