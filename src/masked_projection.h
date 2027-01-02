// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "expression.h"
#include <memory_resource>
#include <optional>
#include <vector>

namespace quixote::detail {
// One bit per input row, with unused tail bits clear. Inputs can be unaligned.
uint64_t SelectInt64Masks(const std::byte*, uint64_t rows, int64_t value,
                          bool less, uint64_t* masks) noexcept;
// selected is the mask population. Output is separate from inputs/masks and
// holds exactly selected values. Inputs may alias; addition wraps modulo 2^64,
// so CheckMaskedSums() comes first.
void AddMaskedInt64(const std::byte*, const std::byte*, uint64_t rows,
                    const uint64_t* masks, uint64_t selected, std::byte* output) noexcept;
// Fails if the sum of the two numbers leaves the type in a row of the masks.
void CheckMaskedSums(const BoundExpr& sum, const std::byte* left, const std::byte* right, uint64_t rows, const uint64_t* masks);
bool SupportsMaskedProjection(const BoundPlan&) noexcept;
uint64_t SelectProjectionMasks(const BoundPlan&, std::span<const Column>, uint64_t begin,
    uint64_t count, std::pmr::vector<uint64_t>& masks, ProfileSlot* filter);
std::optional<Batch> ProjectMasked(const std::shared_ptr<QueryBudget>&,
    const BoundPlan&, std::span<const Column>, uint64_t begin, uint64_t count,
    std::pmr::vector<uint64_t>& masks, ProfileSlot* filter = nullptr);
}
