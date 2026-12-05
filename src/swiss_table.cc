// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "swiss_table.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace quixote::detail {

constexpr uint64_t kHighBitOfEachByte = 0x8080808080808080ULL;

// Scan bytes in block in reverse and stop as soon
// as a position of interest is found.
//
// Positions of interest:
// a) slot with a matching stamp is encountered,
// b) first empty slot is encountered,
// c) we reach the end of the block.
//
// Optionally an index of the first slot to start the search from can be specified. In
// this case slots before it will be ignored.
//
template <bool use_start_slot>
inline void SwissTable::search_block(uint64_t block, int stamp, int start_slot,
                                     int* out_slot, int* out_match_found) const {
  // Filled slot bytes have the highest bit set to 0 and empty slots are equal to 0x80.
  uint64_t block_high_bits = block & kHighBitOfEachByte;

  // Replicate 7-bit stamp to all non-empty slots, leaving zeroes for empty slots.
  uint64_t stamp_pattern = stamp * ((block_high_bits ^ kHighBitOfEachByte) >> 7);

  // If we xor this pattern with block status bytes we get in individual bytes:
  // a) 0x00, for filled slots matching the stamp,
  // b) 0x00 < x < 0x80, for filled slots not matching the stamp,
  // c) 0x80, for empty slots.
  uint64_t block_xor_pattern = block ^ stamp_pattern;

  // If we then add 0x7f to every byte, we get:
  // a) 0x7F
  // b) 0x80 <= x < 0xFF
  // c) 0xFF
  uint64_t match_base = block_xor_pattern + ~kHighBitOfEachByte;

  // The highest bit now tells us if we have a match (0) or not (1).
  // We will negate the bits so that match is represented by a set bit.
  uint64_t matches = ~match_base;

  // Clear 7 non-relevant bits in each byte.
  // Also clear bytes that correspond to slots that we were supposed to
  // skip due to provided start slot index.
  // Note: the highest byte corresponds to the first slot.
  if (use_start_slot) {
    matches &= kHighBitOfEachByte >> (8 * start_slot);
  } else {
    matches &= kHighBitOfEachByte;
  }

  // In case when there are no matches in slots and the block is full (no empty slots),
  // pretend that there is a match in the last slot.
  //
  matches |= (~block_high_bits & 0x80);

  // We get 0 if there are no matches
  *out_match_found = (matches == 0 ? 0 : 1);

  // Now if we or with the highest bits of the block and scan zero bits in reverse, we get
  // 8x slot index that we were looking for. This formula works in all three cases a), b)
  // and c).
  *out_slot = static_cast<int>(std::countl_zero(matches | block_high_bits) >> 3);
}

template <typename T, bool use_selection>
void SwissTable::extract_group_ids_imp(const int num_keys, const uint16_t* selection,
                                       const uint32_t* hashes, const uint8_t* local_slots,
                                       uint32_t* out_group_ids) const {
  const auto* slots = reinterpret_cast<const uint8_t*>(blocks_.data()) + bytes_status_in_block_;
  if (log_blocks_ == 0) {
    assert(sizeof(T) == sizeof(uint8_t));
    for (int i = 0; i < num_keys; ++i) {
      uint32_t id = use_selection ? selection[i] : i;
      out_group_ids[id] = slots[local_slots[id]];
    }
  } else {
    const auto shift = bits_hash_ - log_blocks_;
    constexpr int block_bytes = bytes_status_in_block_ + kSlotsPerBlock * sizeof(T);
    assert(sizeof(T) * 8 == num_groupid_bits_from_log_blocks(log_blocks_));
    for (int i = 0; i < num_keys; ++i) {
      uint32_t id = use_selection ? selection[i] : i;
      const auto block = hashes[id] >> shift;
      out_group_ids[id] = swiss_util::SafeLoadAs<T>(
          slots + uint64_t{block} * block_bytes + sizeof(T) * local_slots[id]);
    }
  }
}

void SwissTable::extract_group_ids(const int num_keys, const uint16_t* optional_selection,
                                   const uint32_t* hashes, const uint8_t* local_slots,
                                   uint32_t* out_group_ids) const {
  int num_processed = 0;
  // Optimistically use simplified lookup involving only a start block to find
  // a single group id candidate for every input.
  int num_groupid_bits = num_groupid_bits_from_log_blocks(log_blocks_);
  switch (num_groupid_bits) {
    case 8:
      if (optional_selection) {
        extract_group_ids_imp<uint8_t, true>(num_keys, optional_selection, hashes,
                                             local_slots, out_group_ids);
      } else {
        extract_group_ids_imp<uint8_t, false>(
            num_keys - num_processed, nullptr, hashes + num_processed,
            local_slots + num_processed, out_group_ids + num_processed);
      }
      break;
    case 16:
      if (optional_selection) {
        extract_group_ids_imp<uint16_t, true>(num_keys, optional_selection, hashes,
                                              local_slots, out_group_ids);
      } else {
        extract_group_ids_imp<uint16_t, false>(
            num_keys - num_processed, nullptr, hashes + num_processed,
            local_slots + num_processed, out_group_ids + num_processed);
      }
      break;
    case 32:
      if (optional_selection) {
        extract_group_ids_imp<uint32_t, true>(num_keys, optional_selection, hashes,
                                              local_slots, out_group_ids);
      } else {
        extract_group_ids_imp<uint32_t, false>(
            num_keys - num_processed, nullptr, hashes + num_processed,
            local_slots + num_processed, out_group_ids + num_processed);
      }
      break;
    default:
      assert(false);
  }
}

void SwissTable::init_slot_ids(const int num_keys, const uint16_t* selection,
                               const uint32_t* hashes, const uint8_t* local_slots,
                               const uint8_t* match_bitvector,
                               uint32_t* out_slot_ids) const {
  assert(selection);
  if (log_blocks_ == 0) {
    for (int i = 0; i < num_keys; ++i) {
      uint16_t id = selection[i];
      uint32_t match = swiss_util::GetBit(match_bitvector, id) ? 1 : 0;
      uint32_t slot_id = local_slots[id] + match;
      out_slot_ids[id] = slot_id;
    }
  } else {
    for (int i = 0; i < num_keys; ++i) {
      uint16_t id = selection[i];
      uint32_t hash = hashes[id];
      uint32_t iblock = block_id_from_hash(hash, log_blocks_);
      uint32_t match = swiss_util::GetBit(match_bitvector, id) ? 1 : 0;
      uint32_t slot_id = global_slot_id(iblock, local_slots[id] + match);
      out_slot_ids[id] = slot_id;
    }
  }
}

void SwissTable::init_slot_ids_for_new_keys(uint32_t num_ids, const uint16_t* ids,
                                            const uint32_t* hashes,
                                            uint32_t* slot_ids) const {
  int num_groupid_bits = num_groupid_bits_from_log_blocks(log_blocks_);
  int num_block_bytes = num_block_bytes_from_num_groupid_bits(num_groupid_bits);
  if (log_blocks_ == 0) {
    uint64_t block = blocks_[0];
    uint32_t empty_slot =
        static_cast<uint32_t>(kSlotsPerBlock - std::popcount(block & kHighBitOfEachByte));
    for (uint32_t i = 0; i < num_ids; ++i) {
      int id = ids[i];
      slot_ids[id] = empty_slot;
    }
  } else {
    for (uint32_t i = 0; i < num_ids; ++i) {
      int id = ids[i];
      uint32_t hash = hashes[id];
      uint32_t iblock = block_id_from_hash(hash, log_blocks_);
      uint64_t block;
      for (;;) {
        block = *reinterpret_cast<const uint64_t*>(block_data(iblock, num_block_bytes));
        block &= kHighBitOfEachByte;
        if (block) {
          break;
        }
        iblock = (iblock + 1) & ((1 << log_blocks_) - 1);
      }
      uint32_t empty_slot = static_cast<int>(kSlotsPerBlock - std::popcount(block));
      slot_ids[id] = global_slot_id(iblock, empty_slot);
    }
  }
}

// Quickly filter out keys that have no matches based only on hash value and the
// corresponding starting 64-bit block of slot status bytes. May return false positives.
//
void SwissTable::early_filter_imp(const int num_keys, const uint32_t* hashes,
                                  uint8_t* out_match_bitvector,
                                  uint8_t* out_local_slots) const {
  // Clear the output bit vector
  memset(out_match_bitvector, 0, (num_keys + 7) / 8);

  // Based on the size of the table, prepare bit number constants.
  uint32_t stamp_mask = (1 << bits_stamp_) - 1;
  int num_groupid_bits = num_groupid_bits_from_log_blocks(log_blocks_);
  int num_block_bytes = num_block_bytes_from_num_groupid_bits(num_groupid_bits);

  for (int i = 0; i < num_keys; ++i) {
    // Extract from hash: block index and stamp
    //
    uint32_t hash = hashes[i];
    uint32_t iblock = hash >> bits_shift_for_block_and_stamp_;
    uint32_t stamp = iblock & stamp_mask;
    iblock >>= bits_shift_for_block_;

    const uint8_t* blockbase = block_data(iblock, num_block_bytes);
    assert(num_block_bytes % sizeof(uint64_t) == 0);
    uint64_t block = *reinterpret_cast<const uint64_t*>(blockbase);

    // Call helper functions to obtain the output triplet:
    // - match (of a stamp) found flag
    // - number of slots to skip before resuming further search, in case of no match or
    // false positive
    int match_found;
    int islot_in_block;
    search_block<false>(block, stamp, 0, &islot_in_block, &match_found);

    out_match_bitvector[i / 8] |= match_found << (i & 7);
    out_local_slots[i] = static_cast<uint8_t>(islot_in_block);
  }
}

// How many groups we can keep in the hash table without the need for resizing.
// When we reach this limit, we need to break processing of any further rows and resize.
//
int64_t SwissTable::num_groups_for_resize() const {
  // Consider N = 9 (aka 2 ^ 9 = 512 blocks) as small.
  // When N = 9, a slot id takes N + 3 = 12 bits, rounded up to 16 bits. This is also the
  // number of bits needed for a key id. Since each slot stores a status byte and a key
  // id, then a slot takes 1 byte + 16 bits = 3 bytes. Therefore a block of 8 slots takes
  // 24 bytes. The threshold of a small hash table ends up being 24 bytes * 512 = 12 KB.
  constexpr int log_blocks_small_ = 9;
  int64_t num_slots = num_slots_from_log_blocks(log_blocks_);
  if (log_blocks_ <= log_blocks_small_) {
    // Resize small hash tables when 50% full.
    return num_slots / 2;
  } else {
    // Resize large hash tables when 75% full.
    return num_slots * 3 / 4;
  }
}

uint32_t SwissTable::wrap_global_slot_id(uint32_t global_slot_id) const {
  uint32_t global_slot_id_mask =
      static_cast<uint32_t>((1ULL << (log_blocks_ + kLogSlotsPerBlock)) - 1ULL);
  return global_slot_id & global_slot_id_mask;
}

#if defined(QUIXOTE_HAS_SWISS_AVX2)
int FilterGroupIdsAvx2(int, const uint32_t*, uint8_t*, uint8_t*, uint32_t*, const uint8_t*,
                       int, int, int, int);
#elif defined(__aarch64__) && defined(__ARM_NEON)
template<bool ExtractIds>
static int FilterBlocksNeon(int num_keys, const uint32_t* hashes, uint8_t* out_match_bitvector,
                            uint8_t* out_local_slots, uint32_t* ids, const uint8_t* blocks,
                            int block_bytes, int id_bytes, int hash_shift, int block_shift) {
  int num_processed = 0;
  const auto empty_byte = vdupq_n_u8(0x80);
  const auto last_slot = vreinterpretq_u8_u64(vdupq_n_u64(0xff));
  auto lookup_pair = [&](int row) {
    const auto left = hashes[row] >> hash_shift;
    const auto right = hashes[row + 1] >> hash_shift;
    const auto* a = blocks + uint64_t(left >> block_shift) * block_bytes;
    const auto* b = blocks + uint64_t(right >> block_shift) * block_bytes;
    const auto controls = vcombine_u8(vld1_u8(a), vld1_u8(b));
    const auto stamps = vcombine_u8(vdup_n_u8(left & 0x7f), vdup_n_u8(right & 0x7f));
    const auto empty = vceqq_u8(controls, empty_byte);
    // A full block with no stamp hit still needs an exact lookup past its end.
    const auto hits = vorrq_u8(vceqq_u8(controls, stamps), vbicq_u8(last_slot, empty));
    const auto candidates = vreinterpretq_u64_u8(vorrq_u8(hits, empty));
    const auto hit_words = vreinterpretq_u64_u8(hits);
    out_local_slots[row] = std::countl_zero(vgetq_lane_u64(candidates, 0)) / 8;
    out_local_slots[row + 1] = std::countl_zero(vgetq_lane_u64(candidates, 1)) / 8;
    if constexpr (ExtractIds) {
      const auto mask = UINT32_MAX >> (32 - 8 * id_bytes);
      ids[row] = swiss_util::SafeLoadAs<uint32_t>(a + 8 + out_local_slots[row] * id_bytes) & mask;
      ids[row + 1] = swiss_util::SafeLoadAs<uint32_t>(b + 8 + out_local_slots[row + 1] * id_bytes) & mask;
    }
    return (vgetq_lane_u64(hit_words, 0) != 0) | ((vgetq_lane_u64(hit_words, 1) != 0) << 1);
  };
  for (; num_processed + 8 <= num_keys; num_processed += 8) {
    const auto p0 = lookup_pair(num_processed);
    const auto p1 = lookup_pair(num_processed + 2);
    const auto p2 = lookup_pair(num_processed + 4);
    const auto p3 = lookup_pair(num_processed + 6);
    out_match_bitvector[num_processed / 8] = p0 | (p1 << 2) | (p2 << 4) | (p3 << 6);
  }
  return num_processed;
}
#endif

void SwissTable::prefetch_blocks(int count, const uint32_t* hashes) const {
  if (log_blocks_ < 10) return;
  const auto stride = num_block_bytes_from_num_groupid_bits(num_groupid_bits_from_log_blocks(log_blocks_));
  for (int i = 0; i < count; ++i) {
    const auto id = (hashes[i] >> bits_shift_for_block_and_stamp_) >> bits_shift_for_block_;
    __builtin_prefetch(block_data(id, stride), 0, 1);
  }
}

void SwissTable::early_filter(const int num_keys, const uint32_t* hashes,
                              uint8_t* out_match_bitvector,
                              uint8_t* out_local_slots) const {
  // Optimistically use simplified lookup involving only a start block to find
  // a single group id candidate for every input.
  int num_processed = 0;
#if defined(QUIXOTE_HAS_SWISS_AVX2)
  if (__builtin_cpu_supports("avx2")) {
    num_processed =
        early_filter_imp_avx2_x8(num_keys, hashes, out_match_bitvector, out_local_slots);
  }
#elif defined(__aarch64__) && defined(__ARM_NEON)
  const int block_bytes = num_block_bytes_from_num_groupid_bits(
      num_groupid_bits_from_log_blocks(log_blocks_));
  const auto* blocks = reinterpret_cast<const uint8_t*>(blocks_.data());
  const int hash_shift = bits_shift_for_block_and_stamp_;
  const int block_shift = bits_shift_for_block_;
  num_processed = FilterBlocksNeon<false>(num_keys, hashes, out_match_bitvector,
      out_local_slots, nullptr, blocks, block_bytes, 0, hash_shift, block_shift);
#endif
  if (num_processed < num_keys) {
    early_filter_imp(num_keys - num_processed, hashes + num_processed,
                     out_match_bitvector + num_processed / 8,
                     out_local_slots + num_processed);
  }
}

// The density decision is made once in find(). A null selection compares all
// rows. Sparse callers can compact the selection in place.
void SwissTable::run_comparisons(int num_keys, const uint16_t* selection,
                                 const uint32_t* groupids, int* out_num_not_equal,
                                 uint16_t* out_not_equal_selection,
                                 const EqualImpl& equal_impl, void* callback_ctx) const {
  uint32_t mismatches = 0;
  if (num_keys)
    equal_impl(num_keys, selection, groupids, &mismatches, out_not_equal_selection, callback_ctx);
  *out_num_not_equal = mismatches;
}

// Given starting slot index, search blocks for a matching stamp
// until one is found or an empty slot is reached.
// If the search stopped on a non-empty slot, output corresponding
// group id from that slot.
//
// Return true if a match was found.
//
bool SwissTable::find_next_stamp_match(const uint32_t hash, const uint32_t in_slot_id,
                                       uint32_t* out_slot_id,
                                       uint32_t* out_group_id) const {
  const int num_groupid_bits = num_groupid_bits_from_log_blocks(log_blocks_);
  const int num_block_bytes = num_block_bytes_from_num_groupid_bits(num_groupid_bits);
  const int group_id_mask = group_id_mask_from_num_groupid_bits(num_groupid_bits);
  constexpr uint64_t stamp_mask = 0x7f;
  const int stamp =
      static_cast<int>((hash >> bits_shift_for_block_and_stamp_) & stamp_mask);
  uint32_t start_slot_id = wrap_global_slot_id(in_slot_id);
  int match_found;
  int local_slot;
  const uint8_t* blockbase;
  for (;;) {
    blockbase = block_data(start_slot_id >> kLogSlotsPerBlock, num_block_bytes);
    uint64_t block = *reinterpret_cast<const uint64_t*>(blockbase);

    search_block<true>(block, stamp, start_slot_id & kLocalSlotMask, &local_slot,
                       &match_found);

    start_slot_id =
        wrap_global_slot_id((start_slot_id & ~kLocalSlotMask) + local_slot + match_found);

    // Match found can be 1 in two cases:
    // - match was found
    // - match was not found in a full block
    // In the second case search needs to continue in the next block.
    if (match_found == 0 || blockbase[kMaxLocalSlot - local_slot] == stamp) {
      break;
    }
  }

  *out_group_id =
      extract_group_id(blockbase, local_slot, num_groupid_bits, group_id_mask);
  *out_slot_id = start_slot_id;

  return match_found;
}

// Find method is the continuation of processing from early_filter.
// Its input consists of hash values and the output of early_filter.
// It updates match bit-vector, clearing it from any false positives
// that might have been left by early_filter.
// It also outputs group ids, which are needed to be able to execute
// key comparisons. The caller may discard group ids if only the
// match flag is of interest.
//
void SwissTable::find(const int num_keys, const uint32_t* hashes,
                      uint8_t* inout_match_bitvector, const uint8_t* local_slots,
                      uint32_t* out_group_ids, swiss_util::TempVectorStack* temp_stack,
                      const EqualImpl& equal_impl, void* callback_ctx) const {
  // Temporary selection vector.
  // It will hold ids of keys for which we do not know yet
  // if they have a match in hash table or not.
  //
  // Initially the set of these keys is represented by input
  // match bit-vector. Eventually we switch from this bit-vector
  // to array of ids.
  //
  assert(num_keys <= kMiniBatchLength);
  auto ids_buf = swiss_util::TempVectorHolder<uint16_t>(temp_stack, num_keys);
  uint16_t* ids = ids_buf.mutable_data();
  int num_ids;

  int64_t num_matches = swiss_util::bit_util::CountSetBits(inout_match_bitvector, num_keys);

  // If there is a high density of selected input rows
  // (majority of them are present in the selection),
  // we may run some computation on all of the input rows ignoring
  // selection and then filter the output of this computation
  // (pre-filtering vs post-filtering).
  //
  bool visit_all = num_matches > 0 && num_matches > 3 * num_keys / 4;
  if (visit_all) {
    extract_group_ids(num_keys, nullptr, hashes, local_slots, out_group_ids);
    run_comparisons(num_keys, nullptr, out_group_ids, &num_ids,
                    ids, equal_impl, callback_ctx);
  } else {
    swiss_util::bit_util::bits_to_indexes(1, num_keys, inout_match_bitvector,
                                    &num_ids, ids);
    extract_group_ids(num_ids, ids, hashes, local_slots, out_group_ids);
    run_comparisons(num_ids, ids, out_group_ids, &num_ids, ids, equal_impl,
                    callback_ctx);
  }

  if (num_ids == 0) {
    return;
  }

  auto slot_ids_buf = swiss_util::TempVectorHolder<uint32_t>(temp_stack, num_keys);
  uint32_t* slot_ids = slot_ids_buf.mutable_data();
  init_slot_ids(num_ids, ids, hashes, local_slots, inout_match_bitvector, slot_ids);

  while (num_ids > 0) {
    int num_ids_last_iteration = num_ids;
    num_ids = 0;
    for (int i = 0; i < num_ids_last_iteration; ++i) {
      int id = ids[i];
      uint32_t next_slot_id;
      bool match_found = find_next_stamp_match(hashes[id], slot_ids[id], &next_slot_id,
                                               &(out_group_ids[id]));
      slot_ids[id] = next_slot_id;
      // If next match was not found then clear match bit in a bit vector
      if (!match_found) {
        swiss_util::ClearBit(inout_match_bitvector, id);
      } else {
        ids[num_ids++] = id;
      }
    }

    run_comparisons(num_ids, ids, out_group_ids, &num_ids, ids, equal_impl,
                    callback_ctx);
  }
}

// Single-column batches can resolve an exact hit while its control block and
// compact IDs are hot. Continue from this slot on collisions or block overflow.
int SwissTable::find_one_batch(int count, const uint32_t* hashes, const int64_t* keys,
                               const uint8_t* valid, const int64_t* stored_keys,
                               const uint8_t* stored_valid, uint32_t* ids,
                               uint16_t* missing) const {
  const auto width = num_groupid_bits_from_log_blocks(log_blocks_);
  const auto stride = num_block_bytes_from_num_groupid_bits(width);
  const auto* blocks = reinterpret_cast<const uint8_t*>(blocks_.data());
  std::array<uint8_t, kMiniBatchLength> slots;
  std::array<uint8_t, kMiniBatchLength / 8> matches{};
  int processed = 0;
#if defined(QUIXOTE_HAS_SWISS_AVX2)
  if (__builtin_cpu_supports("avx2") && (uint64_t(stride) << log_blocks_) <= INT32_MAX)
    processed = FilterGroupIdsAvx2(count, hashes, matches.data(), slots.data(), ids, blocks,
        stride, width / 8, bits_shift_for_block_and_stamp_, bits_shift_for_block_);
#elif defined(__aarch64__) && defined(__ARM_NEON)
  processed = FilterBlocksNeon<true>(count, hashes, matches.data(), slots.data(), ids, blocks,
      stride, width / 8, bits_shift_for_block_and_stamp_, bits_shift_for_block_);
#endif
  const auto mask = UINT32_MAX >> (32 - width);
  for (int row = processed; row < count; ++row) {
    const auto header = hashes[row] >> bits_shift_for_block_and_stamp_;
    const auto* block = block_data(header >> bits_shift_for_block_, stride);
    int slot, match;
    search_block<false>(swiss_util::SafeLoadAs<uint64_t>(block), header & 127, 0, &slot, &match);
    slots[row] = slot;
    matches[row / 8] |= match << (row % 8);
    ids[row] = swiss_util::SafeLoadAs<uint32_t>(block + 8 + slot * (width / 8)) & mask;
  }
  int absent = 0;
  for (int row = 0; row < count; ++row) {
    if ((matches[row / 8] >> (row % 8)) & 1) {
      auto id = ids[row];
      if (stored_keys[id] == keys[row] && stored_valid[id] == valid[row]) continue;
      const auto header = hashes[row] >> bits_shift_for_block_and_stamp_;
      auto next = global_slot_id(header >> bits_shift_for_block_, slots[row]) + 1;
      bool found = false;
      while (find_next_stamp_match(hashes[row], next, &next, &id)) {
        if (stored_keys[id] == keys[row] && stored_valid[id] == valid[row]) {
          ids[row] = id;
          found = true;
          break;
        }
      }
      if (found) continue;
    }
    missing[absent++] = row;
  }
  return absent;
}

// Slow processing of input keys in the most generic case.
// Handles inserting new keys.
// Preexisting keys will be handled correctly, although the intended use is for this
// call to follow a call to find() method, which would only pass on new keys that were
// not present in the hash table.
//
// Run a single round of slot search - comparison or insert - filter unprocessed.
// Update selection vector to reflect which items have been processed.
// Ids in selection vector do not have to be sorted.
//
void SwissTable::map_new_keys_helper(
    const uint32_t* hashes, uint32_t* inout_num_selected, uint16_t* inout_selection,
    bool* out_need_resize, uint32_t* out_group_ids, uint32_t* inout_next_slot_ids,
    swiss_util::TempVectorStack* temp_stack, const EqualImpl& equal_impl,
    const AppendImpl& append_impl, void* callback_ctx) {
  auto num_groups_limit = num_groups_for_resize();
  assert(num_inserted_ < num_groups_limit);

  // Temporary arrays are of limited size.
  // The input needs to be split into smaller portions if it exceeds that limit.
  //
  assert(*inout_num_selected <= kMiniBatchLength);

  size_t num_bytes_for_bits = (*inout_num_selected + 7) / 8 + bytes_status_in_block_;
  auto match_bitvector_buf = swiss_util::TempVectorHolder<uint8_t>(
      temp_stack, static_cast<uint32_t>(num_bytes_for_bits));
  uint8_t* match_bitvector = match_bitvector_buf.mutable_data();
  memset(match_bitvector, 0xff, num_bytes_for_bits);

  // Check the alignment of the input selection vector
  assert((reinterpret_cast<uint64_t>(inout_selection) & 1) == 0);

  uint32_t num_inserted_new = 0;
  uint32_t num_processed;
  for (num_processed = 0; num_processed < *inout_num_selected; ++num_processed) {
    // row id in original batch
    int id = inout_selection[num_processed];
    bool match_found =
        find_next_stamp_match(hashes[id], inout_next_slot_ids[id],
                              &inout_next_slot_ids[id], &out_group_ids[id]);
    if (!match_found) {
      // If we reach the empty slot we insert key for new group
      //
      out_group_ids[id] = num_inserted_ + num_inserted_new;
      insert_into_empty_slot(inout_next_slot_ids[id], hashes[id], out_group_ids[id]);
      this->hashes()[inout_next_slot_ids[id]] = hashes[id];
      swiss_util::ClearBit(match_bitvector, num_processed);
      ++num_inserted_new;

      // We need to break processing and have the caller of this function resize hash
      // table if we reach the limit of the number of groups present.
      //
      if (num_inserted_ + num_inserted_new == num_groups_limit) {
        ++num_processed;
        break;
      }
    }
  }

  auto temp_ids_buffer =
      swiss_util::TempVectorHolder<uint16_t>(temp_stack, *inout_num_selected);
  uint16_t* temp_ids = temp_ids_buffer.mutable_data();
  int num_temp_ids = 0;

  // Copy keys for newly inserted rows using callback
  //
  swiss_util::bit_util::bits_filter_indexes(0, num_processed, match_bitvector,
                                      inout_selection, &num_temp_ids, temp_ids);
  assert(static_cast<int>(num_inserted_new) == num_temp_ids);
  append_impl(num_inserted_new, temp_ids, callback_ctx);
  num_inserted_ += num_inserted_new;

  // Evaluate comparisons and append ids of rows that failed it to the non-match set.
  swiss_util::bit_util::bits_filter_indexes(1, num_processed, match_bitvector,
                                      inout_selection, &num_temp_ids, temp_ids);
  run_comparisons(num_temp_ids, temp_ids, out_group_ids, &num_temp_ids, temp_ids,
                  equal_impl, callback_ctx);

  if (num_temp_ids > 0) {
    memcpy(inout_selection, temp_ids, sizeof(uint16_t) * num_temp_ids);
  }
  // Append ids of any unprocessed entries if we aborted processing due to the need
  // to resize.
  if (num_processed < *inout_num_selected) {
    memmove(inout_selection + num_temp_ids, inout_selection + num_processed,
            sizeof(uint16_t) * (*inout_num_selected - num_processed));
  }
  *inout_num_selected = num_temp_ids + (*inout_num_selected - num_processed);

  *out_need_resize = (num_inserted_ == num_groups_limit);
  return;
}

// Do inserts and find group ids for a set of new keys (with possible duplicates within
// this set).
//
void SwissTable::map_new_keys(uint32_t num_ids, uint16_t* ids, const uint32_t* hashes,
                                uint32_t* group_ids, swiss_util::TempVectorStack* temp_stack,
                                const EqualImpl& equal_impl,
                                const AppendImpl& append_impl, void* callback_ctx) {
  if (num_ids == 0) {
    return;
  }

  uint16_t max_id = ids[0];
  for (uint32_t i = 1; i < num_ids; ++i) {
    max_id = std::max(max_id, ids[i]);
  }

  // Temporary buffers have limited size.
  // Caller is responsible for splitting larger input arrays into smaller chunks.
  assert(num_ids <= kMiniBatchLength);
  assert(max_id < kMiniBatchLength);

  // Allocate temporary buffers for slot ids and initialize them
  auto slot_ids_buf = swiss_util::TempVectorHolder<uint32_t>(temp_stack, max_id + 1);
  uint32_t* slot_ids = slot_ids_buf.mutable_data();
  init_slot_ids_for_new_keys(num_ids, ids, hashes, slot_ids);

  do {
    // A single round of slow-pass (robust) lookup or insert.
    // A single round ends with either a single comparison verifying the match
    // candidate or inserting a new key. A single round of slow-pass may return early
    // if we reach the limit of the number of groups due to inserts of new keys. In
    // that case we need to resize and recalculating starting global slot ids for new
    // bigger hash table.
    bool out_of_capacity;
    map_new_keys_helper(hashes, &num_ids, ids, &out_of_capacity, group_ids,
                                      slot_ids, temp_stack, equal_impl, append_impl,
                                      callback_ctx);
    if (out_of_capacity) {
      grow_double();
      // Reset start slot ids for still unprocessed input keys.
      //
      for (uint32_t i = 0; i < num_ids; ++i) {
        // First slot in the new starting block
        const int16_t id = ids[i];
        uint32_t block_id = block_id_from_hash(hashes[id], log_blocks_);
        slot_ids[id] = global_slot_id(block_id, /*local_slot_id=*/0);
      }
    }
  } while (num_ids > 0);

  return;
}

void SwissTable::grow_double() {
  if (log_blocks_ == 29)
    throw EngineError(ErrorCode::ResourceLimit, "too many groups");
  // Before and after metadata
  int num_group_id_bits_before = num_groupid_bits_from_log_blocks(log_blocks_);
  int num_group_id_bits_after = num_groupid_bits_from_log_blocks(log_blocks_ + 1);
  uint32_t group_id_mask_before =
      group_id_mask_from_num_groupid_bits(num_group_id_bits_before);
  int log_blocks_after = log_blocks_ + 1;
  int bits_shift_for_block_and_stamp_after =
      ComputeBitsShiftForBlockAndStamp(log_blocks_after);
  int bits_shift_for_block_after = ComputeBitsShiftForBlock(log_blocks_after);
  int block_size_before = num_block_bytes_from_num_groupid_bits(num_group_id_bits_before);
  int block_size_after = num_block_bytes_from_num_groupid_bits(num_group_id_bits_after);
  int64_t block_size_total_after =
      num_bytes_total_blocks(block_size_after, log_blocks_after);
  int64_t hashes_size_total_after =
      (bits_hash_ / 8 * num_slots_from_log_blocks(log_blocks_after)) + padding_;
  constexpr uint32_t stamp_mask = (1 << bits_stamp_) - 1;

  // Allocate both replacements before publishing either one.
  auto* resource = blocks_.get_allocator().resource();
  std::pmr::vector<uint64_t> blocks_new(block_size_total_after / 8, 0, resource);
  std::pmr::vector<uint32_t> hashes_new_buffer(hashes_size_total_after / 4, resource);
  auto* hashes_new = hashes_new_buffer.data();

  // First pass over all old blocks.
  // Reinsert entries that were not in the overflow block
  // (block other than selected by hash bits corresponding to the entry).
  for (int i = 0; i < (1 << log_blocks_); ++i) {
    // How many full slots in this block
    const uint8_t* block_base = block_data(i, block_size_before);
    uint8_t* double_block_base_new =
        mutable_block_data(reinterpret_cast<uint8_t*>(blocks_new.data()), 2 * i, block_size_after);
    uint64_t block = *reinterpret_cast<const uint64_t*>(block_base);

    uint32_t full_slots = std::countl_zero(block & kHighBitOfEachByte) >> 3;
    uint32_t full_slots_new[2];
    full_slots_new[0] = full_slots_new[1] = 0;
    swiss_util::SafeStore(double_block_base_new, kHighBitOfEachByte);
    swiss_util::SafeStore(double_block_base_new + block_size_after, kHighBitOfEachByte);

    for (uint32_t j = 0; j < full_slots; ++j) {
      uint32_t slot_id = global_slot_id(i, j);
      uint32_t hash = hashes()[slot_id];
      uint32_t block_id_new = block_id_from_hash(hash, log_blocks_after);
      bool is_overflow_entry = ((block_id_new >> 1) != static_cast<uint64_t>(i));
      if (is_overflow_entry) {
        continue;
      }

      uint32_t ihalf = block_id_new & 1;
      uint8_t stamp_new = (hash >> bits_shift_for_block_and_stamp_after) & stamp_mask;
      uint32_t group_id =
          extract_group_id(block_base, j, num_group_id_bits_before, group_id_mask_before);
      uint32_t slot_id_new = global_slot_id(i * 2 + ihalf, full_slots_new[ihalf]);
      hashes_new[slot_id_new] = hash;
      uint8_t* block_base_new = double_block_base_new + ihalf * block_size_after;
      block_base_new[kMaxLocalSlot - full_slots_new[ihalf]] = stamp_new;
      int group_id_bit_offs_new = full_slots_new[ihalf] * num_group_id_bits_after;
      uint64_t* ptr = reinterpret_cast<uint64_t*>(
          block_base_new + bytes_status_in_block_ + (group_id_bit_offs_new >> 3));
      swiss_util::SafeStore(ptr, swiss_util::SafeLoad(ptr) | (static_cast<uint64_t>(group_id)
                                                  << (group_id_bit_offs_new & 7)));
      full_slots_new[ihalf]++;
    }
  }

  // Second pass over all old blocks.
  // Reinsert entries that were in an overflow block.
  for (int i = 0; i < (1 << log_blocks_); ++i) {
    // How many full slots in this block
    const uint8_t* block_base = block_data(i, block_size_before);
    uint64_t block = swiss_util::SafeLoadAs<uint64_t>(block_base);
    uint32_t full_slots = std::countl_zero(block & kHighBitOfEachByte) >> 3;

    for (uint32_t j = 0; j < full_slots; ++j) {
      uint32_t slot_id = global_slot_id(i, j);
      uint32_t hash = hashes()[slot_id];
      uint32_t block_id_new = block_id_from_hash(hash, log_blocks_after);
      bool is_overflow_entry = ((block_id_new >> 1) != static_cast<uint64_t>(i));
      if (!is_overflow_entry) {
        continue;
      }

      uint32_t group_id =
          extract_group_id(block_base, j, num_group_id_bits_before, group_id_mask_before);
      uint8_t stamp_new = (hash >> bits_shift_for_block_and_stamp_after) & stamp_mask;

      uint8_t* block_base_new =
          mutable_block_data(reinterpret_cast<uint8_t*>(blocks_new.data()), block_id_new, block_size_after);
      uint64_t block_new = swiss_util::SafeLoadAs<uint64_t>(block_base_new);
      int full_slots_new =
          static_cast<int>(std::countl_zero(block_new & kHighBitOfEachByte) >> 3);
      while (full_slots_new == kSlotsPerBlock) {
        block_id_new = (block_id_new + 1) & ((1 << log_blocks_after) - 1);
        block_base_new = mutable_block_data(reinterpret_cast<uint8_t*>(blocks_new.data()), block_id_new,
                                            block_size_after);
        block_new = swiss_util::SafeLoadAs<uint64_t>(block_base_new);
        full_slots_new =
            static_cast<int>(std::countl_zero(block_new & kHighBitOfEachByte) >> 3);
      }

      hashes_new[block_id_new * kSlotsPerBlock + full_slots_new] = hash;
      block_base_new[kMaxLocalSlot - full_slots_new] = stamp_new;
      int group_id_bit_offs_new = full_slots_new * num_group_id_bits_after;
      uint64_t* ptr = reinterpret_cast<uint64_t*>(
          block_base_new + bytes_status_in_block_ + (group_id_bit_offs_new >> 3));
      swiss_util::SafeStore(ptr, swiss_util::SafeLoad(ptr) | (static_cast<uint64_t>(group_id)
                                                  << (group_id_bit_offs_new & 7)));
    }
  }

  blocks_ = std::move(blocks_new);
  hashes_ = std::move(hashes_new_buffer);
  log_blocks_ = log_blocks_after;
  bits_shift_for_block_and_stamp_ = bits_shift_for_block_and_stamp_after;
  bits_shift_for_block_ = bits_shift_for_block_after;

  return;
}

void SwissTable::init() {
  log_blocks_ = 0;
  bits_shift_for_block_and_stamp_ = ComputeBitsShiftForBlockAndStamp(log_blocks_);
  bits_shift_for_block_ = ComputeBitsShiftForBlock(log_blocks_);
  num_inserted_ = 0;
  const int block_bytes = num_block_bytes_from_num_groupid_bits(
      num_groupid_bits_from_log_blocks(log_blocks_));
  blocks_.assign(num_bytes_total_blocks(block_bytes, log_blocks_) / 8, 0);
  swiss_util::SafeStore(reinterpret_cast<uint8_t*>(blocks_.data()), kHighBitOfEachByte);
  hashes_.resize((sizeof(uint32_t) * num_slots_from_log_blocks(log_blocks_) + padding_) / 4);
}

void SwissTable::cleanup() {
  std::pmr::vector<uint64_t>(blocks_.get_allocator().resource()).swap(blocks_);
  std::pmr::vector<uint32_t>(hashes_.get_allocator().resource()).swap(hashes_);
  num_inserted_ = 0;
}

}  // namespace quixote::detail
