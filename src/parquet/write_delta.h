// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <memory_resource>
#include <span>
#include <vector>
#include <cstdint>
#include <type_traits>

namespace quixote::detail::parquet_write {
template<unsigned Count, class Word>
std::make_signed_t<Word> DifferenceBlock(const std::byte* previous, Word* deltas);
template<unsigned Count, class Word>
Word ResidualBlock(Word* data, Word minimum);

// Pack one Parquet hybrid run, padding the last group to eight values.
void PackIds(std::span<const uint32_t> ids, unsigned width, std::span<std::byte> output);

// Native, possibly unaligned INT32/INT64 words, with nulls already removed.
// Input must not alias output. The caller owns the output's memory resource.
void EncodeDelta(std::span<const std::byte> values, unsigned width,
                 std::pmr::vector<std::byte>& output);
// Reject a non-shrinking first block without allocating. False leaves scratch
// output unspecified; true produces a complete encoding smaller than the input.
bool TryEncodeDelta(std::span<const std::byte> values, unsigned width,
                    std::pmr::vector<std::byte>& output);
// Read exactly the requested native integer bytes in order. The producer and
// output are disjoint; a rejected trial may leave the producer partly consumed.
using DeltaRead = void (*)(void*, std::span<std::byte>);
bool TryEncodeDelta(std::size_t count, unsigned width, void* context, DeltaRead read,
                    std::pmr::vector<std::byte>& output);
}  // namespace quixote::detail::parquet_write
