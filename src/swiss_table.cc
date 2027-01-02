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
#include <numeric>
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

void SwissTable::extract_group_ids(const int num_keys, const uint16_t* optional_selection,
                                   const uint32_t* hashes, const uint8_t* local_slots,
                                   uint32_t* out_group_ids) const {
  const auto width = num_groupid_bits_from_log_blocks(log_blocks_);
  const auto stride = num_block_bytes_from_num_groupid_bits(width);
  const auto mask = group_id_mask_from_num_groupid_bits(width);
  auto extract = [&]<bool Selected>() {
    for (int i = 0; i < num_keys; ++i) {
      const int row = Selected ? optional_selection[i] : i;
      const auto block = (hashes[row] >> bits_shift_for_block_and_stamp_) >> bits_shift_for_block_;
      out_group_ids[row] = extract_group_id(block_data(block, stride), local_slots[row], width, mask);
    }
  };
  if (optional_selection) extract.template operator()<true>();
  else extract.template operator()<false>();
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
                                            const uint32_t* hashes, const uint8_t* local_slots,
                                            uint32_t* slot_ids) const {
  for (uint32_t i = 0; i < num_ids; ++i) {
    const int id = ids[i];
    slot_ids[id] = wrap_global_slot_id(first_slot(hashes[id]) + local_slots[id]);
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
int64_t SwissTable::num_groups_for_resize(int log_blocks) {
  // Consider N = 9 (aka 2 ^ 9 = 512 blocks) as small.
  // When N = 9, a slot id takes N + 3 = 12 bits, rounded up to 16 bits. This is also the
  // number of bits needed for a key id. Since each slot stores a status byte and a key
  // id, then a slot takes 1 byte + 16 bits = 3 bytes. Therefore a block of 8 slots takes
  // 24 bytes. The threshold of a small hash table ends up being 24 bytes * 512 = 12 KB.
  constexpr int log_blocks_small_ = 9;
  int64_t num_slots = num_slots_from_log_blocks(log_blocks);
  if (log_blocks <= log_blocks_small_) return num_slots / 2;
  // Once IDs exceed two bytes, leave one empty slot per block on
  // average to avoid doubling large tables that are still growing.
  if (num_groupid_bits_from_log_blocks(log_blocks) > 16) return num_slots * 7 / 8;
  return num_slots * 3 / 4;
}

uint32_t SwissTable::wrap_global_slot_id(uint32_t global_slot_id) const {
  uint32_t global_slot_id_mask =
      static_cast<uint32_t>((1ULL << (log_blocks_ + kLogSlotsPerBlock)) - 1ULL);
  return global_slot_id & global_slot_id_mask;
}

uint8_t SwissTable::skipped_slots(uint32_t hash, uint32_t slot) const {
  return static_cast<uint8_t>(std::min<uint32_t>(wrap_global_slot_id(slot - first_slot(hash)), 255));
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
                      uint8_t* inout_match_bitvector, uint8_t* local_slots,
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
        local_slots[id] = skipped_slots(hashes[id], next_slot_id);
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
                               const uint8_t* stored_valid, uint8_t* slots, uint32_t* ids,
                               uint16_t* missing) const {
  const auto width = num_groupid_bits_from_log_blocks(log_blocks_);
  const auto stride = num_block_bytes_from_num_groupid_bits(width);
  const auto* blocks = reinterpret_cast<const uint8_t*>(blocks_.data());
  std::array<uint8_t, kMiniBatchLength / 8> matches{};
  int processed = 0;
#if defined(QUIXOTE_HAS_SWISS_AVX2)
  if (__builtin_cpu_supports("avx2") && (uint64_t(stride) << log_blocks_) <= INT32_MAX)
    processed = FilterGroupIdsAvx2(count, hashes, matches.data(), slots, ids, blocks,
        stride, width / 8, bits_shift_for_block_and_stamp_, bits_shift_for_block_);
#elif defined(__aarch64__) && defined(__ARM_NEON)
  processed = FilterBlocksNeon<true>(count, hashes, matches.data(), slots, ids, blocks,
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
  // The keys of many groups do not fit the nearest cache. Started for a later row, their loads overlap.
  constexpr uint32_t kLargeTable = 8192;
  constexpr int kKeyAhead = 24;
  const bool ahead = num_inserted_ >= kLargeTable;
  int absent = 0;
  for (int row = 0; row < count; ++row) {
    if (ahead && row + kKeyAhead < count) {
      __builtin_prefetch(stored_keys + ids[row + kKeyAhead]);
      __builtin_prefetch(stored_valid + ids[row + kKeyAhead]);
    }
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
      slots[row] = skipped_slots(hashes[row], next);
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
  auto num_groups_limit = num_groups_for_resize(log_blocks_);
  assert(num_inserted_ < num_groups_limit);

  // Temporary arrays are of limited size.
  // The input needs to be split into smaller portions if it exceeds that limit.
  //
  assert(*inout_num_selected <= kMiniBatchLength);

  // Collect inserts for the append callback and compact possible
  // matches in the input selection. Both lists retain input order.
  auto inserted_buf = swiss_util::TempVectorHolder<uint16_t>(temp_stack, *inout_num_selected);
  auto* inserted = inserted_buf.mutable_data();
  int candidates = 0;
  uint32_t num_inserted_new = 0;
  uint32_t num_processed;
  const int stride = num_block_bytes_from_num_groupid_bits(num_groupid_bits_from_log_blocks(log_blocks_));
  for (num_processed = 0; num_processed < *inout_num_selected; ++num_processed) {
    // row id in original batch
    int id = inout_selection[num_processed];
    // The initial pass already found an empty slot. Only probe again
    // if an earlier row took it, or we're retrying a stamp collision.
    auto& slot = inout_next_slot_ids[id];
    const auto* block = block_data(slot >> kLogSlotsPerBlock, stride);
    if (block[kMaxLocalSlot - (slot & kLocalSlotMask)] == 0x80 ||
        !find_next_stamp_match(hashes[id], slot, &slot, &out_group_ids[id])) {
      // If we reach the empty slot we insert key for new group
      //
      out_group_ids[id] = num_inserted_ + num_inserted_new;
      insert_into_empty_slot(slot, hashes[id], out_group_ids[id]);
      inserted[num_inserted_new++] = id;

      // We need to break processing and have the caller of this function resize hash
      // table if we reach the limit of the number of groups present.
      //
      if (num_inserted_ + num_inserted_new == num_groups_limit) {
        ++num_processed;
        break;
      }
    } else {
      inout_selection[candidates++] = id;
    }
  }

  // Only materialize hashes for new groups. Let the first page grow
  // with small tables, then allocate whole pages for large ones.
  for (uint32_t first = 0; first < num_inserted_new;) {
    if (hashes_.empty() || hashes_.back().size() == kHashesPerPage) {
      auto& page = hashes_.emplace_back();
      if (hashes_.size() > 1) page.reserve(kHashesPerPage);
    }
    auto& page = hashes_.back();
    const auto count = std::min<size_t>(num_inserted_new - first, kHashesPerPage - page.size());
    // Not left to the library, which could take more than a page can have. GrowthBytes knows these steps.
    if (const auto need = page.size() + count; need > page.capacity())
      page.reserve(std::min(kHashesPerPage, std::max(need, 2 * page.capacity())));
    for (size_t i = 0; i < count; ++i) page.push_back(hashes[inserted[first++]]);
  }
  append_impl(num_inserted_new, inserted, callback_ctx);
  num_inserted_ += num_inserted_new;
  run_comparisons(candidates, inout_selection, out_group_ids, &candidates, inout_selection,
                  equal_impl, callback_ctx);

  // Append ids of any unprocessed entries if we aborted processing due to the need
  // to resize.
  if (num_processed < *inout_num_selected) {
    memmove(inout_selection + candidates, inout_selection + num_processed,
            sizeof(uint16_t) * (*inout_num_selected - num_processed));
  }
  *inout_num_selected = candidates + (*inout_num_selected - num_processed);

  *out_need_resize = (num_inserted_ == num_groups_limit);
  return;
}

// Do inserts and find group ids for a set of new keys (with possible duplicates within
// this set).
//
void SwissTable::map_new_keys(uint32_t num_ids, uint16_t* ids, const uint32_t* hashes, const uint8_t* local_slots,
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
  init_slot_ids_for_new_keys(num_ids, ids, hashes, local_slots, slot_ids);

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
      grow_when_full();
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

void SwissTable::map(int count, const uint32_t* hashes, uint32_t* group_ids, swiss_util::TempVectorStack* temp_stack,
                     const EqualImpl& equal_impl, const AppendImpl& append_impl, void* callback_ctx, const OneKey* one) {
  std::array<uint8_t, kMiniBatchLength / 8> matches;
  std::array<uint8_t, kMiniBatchLength> slots;
  std::array<uint16_t, kMiniBatchLength> rows;
  const auto known = num_inserted_;
  prefetch_blocks(count, hashes);
  int left = count;
  if (one && !mostly_new_) {
    left = find_one_batch(count, hashes, one->keys, one->valid, one->stored_keys, one->stored_valid, slots.data(),
                          group_ids, rows.data());
  } else {
    early_filter(count, hashes, matches.data(), slots.data());
    if (mostly_new_) {
      std::iota(rows.begin(), rows.begin() + count, uint16_t{0});
    } else {
      find(count, hashes, matches.data(), slots.data(), group_ids, temp_stack, equal_impl, callback_ctx);
      swiss_util::bit_util::bits_to_indexes(0, count, matches.data(), &left, rows.data());
    }
  }
  if (left) map_new_keys(left, rows.data(), hashes, slots.data(), group_ids, temp_stack, equal_impl, append_impl, callback_ctx);
  mostly_new_ = 4 * (num_inserted_ - known) > 3 * static_cast<uint32_t>(count);
}

void SwissTable::reserve(size_t groups) {
  int next = log_blocks_;
  while (next < 29 && groups >= static_cast<size_t>(num_groups_for_resize(next))) ++next;
  if (next > log_blocks_ && bytes_for(next) <= spare_bytes_) grow(next);
}

void SwissTable::loosen(uint64_t most_bytes) {
  if (hashes_.empty() || log_blocks_ == 29 || !crowded(num_inserted_, log_blocks_) || bytes_for(log_blocks_ + 1) > most_bytes) return;
  try {
    grow(log_blocks_ + 1);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;  // Others can have taken the memory since the caller looked.
  }
}

uint64_t SwissTable::GrowthBytes(size_t groups) const {
  const size_t after = num_inserted_ + groups, pages = hashes_.size();
  uint64_t bytes = 0;
  if (!pages || groups > hashes_.back().capacity() - hashes_.back().size()) {
    // The first page doubles when it is full, and stands beside the last one then. Each other one has its room from the
    // beginning.
    if (pages <= 1) bytes += 3 * std::min(after, kHashesPerPage) * sizeof(uint32_t);
    bytes += ((after + kHashesPerPage - 1) / kHashesPerPage - std::max<size_t>(1, pages)) * kHashesPerPage * sizeof(uint32_t);
  }
  // Each time it is full, a new one stands beside the last one until all groups have moved.
  uint64_t last = 0, most = 0;
  for (int size = log_blocks_; size < 29 && after >= static_cast<size_t>(num_groups_for_resize(size));) {
    size = next_size(size);
    most = std::max(most, last + bytes_for(size));
    last = bytes_for(size);
  }
  return bytes + most;
}

int SwissTable::next_size(int log_blocks) const {
  const int next = std::min(29, log_blocks + 2);
  return bytes_for(next) <= spare_bytes_ ? next : log_blocks + 1;
}

void SwissTable::grow_when_full() {
  if (log_blocks_ == 29)
    throw EngineError(ErrorCode::ResourceLimit, "too many groups");
  grow(next_size(log_blocks_));
}

void SwissTable::grow(int next) {
  const int stride = num_block_bytes_from_num_groupid_bits(num_groupid_bits_from_log_blocks(next));
  const uint32_t block_count = 1u << next;
  std::pmr::vector<uint64_t> blocks(num_bytes_total_blocks(stride, next) / 8, 0, blocks_.get_allocator());
  const size_t words = stride / sizeof(uint64_t);
  for (uint32_t i = 0; i < block_count; ++i) blocks[i * words] = kHighBitOfEachByte;

  blocks_.swap(blocks);
  log_blocks_ = next;
  bits_shift_for_block_and_stamp_ = ComputeBitsShiftForBlockAndStamp(next);
  bits_shift_for_block_ = ComputeBitsShiftForBlock(next);
  uint32_t id = 0;
  for (const auto& page : hashes_) {
    for (size_t i = 0; i < page.size(); ++i) {
      // Start the random reads of the destination controls ahead of
      // reinsertion. Overflow still probes from the home block.
      constexpr size_t lookahead = 32;
      if (i + lookahead < page.size()) {
        const auto home = block_id_from_hash(page[i + lookahead], next);
        __builtin_prefetch(&blocks_[home * words], 1, 1);
      }
      const uint32_t hash = page[i];
      uint32_t block = block_id_from_hash(hash, next);
      auto empty = blocks_[block * words] & kHighBitOfEachByte;
      while (!empty) {
        block = (block + 1) & (block_count - 1);
        empty = blocks_[block * words] & kHighBitOfEachByte;
      }
      insert_into_empty_slot(global_slot_id(block, std::countl_zero(empty) / 8), hash, id++);
    }
  }
  assert(id == num_inserted_);
}

void SwissTable::init_for_merge(uint32_t groups, int bits, uint64_t most_bytes) {
  int log_blocks = bits;
  while (groups >= num_groups_for_resize(log_blocks)) {
    if (log_blocks == 29) throw EngineError(ErrorCode::ResourceLimit, "too many groups");
    ++log_blocks;
  }
  if (log_blocks < 29 && crowded(groups, log_blocks) && bytes_for(log_blocks + 1) <= most_bytes) ++log_blocks;
  const int stride = num_block_bytes_from_num_groupid_bits(num_groupid_bits_from_log_blocks(log_blocks));
  blocks_.assign(num_bytes_total_blocks(stride, log_blocks) / 8, 0);
  for (size_t i = 0; i < size_t{1} << log_blocks; ++i) blocks_[i * (stride / 8)] = kHighBitOfEachByte;
  hashes_.clear();
  log_blocks_ = log_blocks;
  bits_shift_for_block_and_stamp_ = ComputeBitsShiftForBlockAndStamp(log_blocks);
  bits_shift_for_block_ = ComputeBitsShiftForBlock(log_blocks);
  num_inserted_ = groups;
}

bool SwissTable::insert_new_group(uint32_t group, uint32_t hash, uint32_t last_block) {
  const auto words = num_block_bytes_from_num_groupid_bits(num_groupid_bits_from_log_blocks(log_blocks_)) / 8;
  uint32_t block = block_id_from_hash(hash, log_blocks_);
  auto empty = blocks_[size_t{block} * words] & kHighBitOfEachByte;
  while (!empty) {
    if (block == last_block) return false;
    block = (block + 1) & ((1u << log_blocks_) - 1);
    empty = blocks_[size_t{block} * words] & kHighBitOfEachByte;
  }
  insert_into_empty_slot(global_slot_id(block, std::countl_zero(empty) / 8), hash, group);
  return true;
}

void SwissTable::merge_part(const SwissTable& source, uint32_t part, int bits, uint32_t first_group,
                            std::pmr::vector<Overflow>& overflow) {
  assert(bits > 0 && bits <= log_blocks_);
  const uint32_t last_block = ((part + 1) << (log_blocks_ - bits)) - 1;
  uint32_t group = first_group;
  for (const auto& page : source.hashes_) {
    for (const auto shifted : page) {
      const auto hash = shifted >> bits | part << (bits_hash_ - bits);
      if (!insert_new_group(group, hash, last_block)) overflow.push_back({group, hash});
      ++group;
    }
  }
}

void SwissTable::insert_overflow(const std::pmr::vector<Overflow>& overflow) {
  for (const auto [group, hash] : overflow) insert_new_group(group, hash, 1u << log_blocks_);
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
  hashes_.clear();
}

void SwissTable::cleanup() {
  std::pmr::vector<uint64_t>(blocks_.get_allocator().resource()).swap(blocks_);
  decltype(hashes_)(hashes_.get_allocator()).swap(hashes_);
  num_inserted_ = 0;
}

}  // namespace quixote::detail
