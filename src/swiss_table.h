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

#pragma once

#include <cassert>
#include <functional>

#include "swiss_table_util.h"
#include <memory_resource>
#include <vector>

namespace quixote::detail {

// SwissTable is a variant of a hash table implementation.
// This implementation is vectorized, that is: main interface methods take arrays of input
// values and output arrays of result values.
//
// Ported from Arrow's key_map_internal at the pin recorded in
// docs/design/acero-swiss-table-provenance.json.
//
class SwissTable {

 public:
  explicit SwissTable(std::pmr::memory_resource* resource)
      : blocks_(resource), hashes_(resource) { init(); }
  SwissTable(const SwissTable&) = delete;
  SwissTable& operator=(const SwissTable&) = delete;
  SwissTable(SwissTable&&) noexcept = default;

  using EqualImpl =
      std::function<void(int num_keys, const uint16_t* selection /* may be null */,
                         const uint32_t* group_ids, uint32_t* out_num_keys_mismatch,
                         uint16_t* out_selection_mismatch, void* callback_ctx)>;
  using AppendImpl =
      std::function<void(int num_keys, const uint16_t* selection, void* callback_ctx)>;

  void init();

  void cleanup();

  // So many tables like this one share the free memory. A full table then grows to four times its size instead of twice,
  // which moves its groups half as often but can leave more of it empty. It does so only while tables of the new size
  // take at most an eighth of that memory together.
  void share(uint64_t free_bytes, size_t tables) { spare_bytes_ = free_bytes / 8 / tables; }
  // Makes room for so many groups at once, if the same limit allows it.
  void reserve(size_t groups);
  // Once all groups are in: takes twice the room if most of it is used, and if that is at most so many bytes. See crowded().
  void loosen(uint64_t most_bytes);
  // What it allocates at most, beside what it has, while so many more groups come.
  uint64_t GrowthBytes(size_t groups) const;

  void prefetch_blocks(int count, const uint32_t* hashes) const;

  void early_filter(const int num_keys, const uint32_t* hashes,
                    uint8_t* out_match_bitvector, uint8_t* out_local_slots) const;

  void find(const int num_keys, const uint32_t* hashes, uint8_t* inout_match_bitvector,
            uint8_t* inout_local_slots, uint32_t* out_group_ids,
            swiss_util::TempVectorStack* temp_stack, const EqualImpl& equal_impl,
            void* callback_ctx) const;

  int find_one_batch(int count, const uint32_t* hashes, const int64_t* keys,
                     const uint8_t* valid, const int64_t* stored_keys,
                     const uint8_t* stored_valid, uint8_t* local_slots, uint32_t* ids, uint16_t* missing) const;
  // One key for each row of a batch, and those of the groups. They are compared without a callback.
  struct OneKey {
    const int64_t* keys;
    const uint8_t* valid;
    const int64_t* stored_keys;
    const uint8_t* stored_valid;
  };
  // Finds the group of each row, and adds one for each new key. A batch is searched for known keys first, unless most
  // rows of the one before started a group.
  void map(int count, const uint32_t* hashes, uint32_t* group_ids, swiss_util::TempVectorStack* temp_stack,
           const EqualImpl& equal_impl, const AppendImpl& append_impl, void* callback_ctx, const OneKey* one = nullptr);

  // Inserts keys that a lookup of the same batch did not find. `local_slots` says for each how many slots it can skip
  // from the first one of its block. After find or find_one_batch the next slot was empty, unless a key skips 255.
  void map_new_keys(uint32_t num_ids, uint16_t* ids, const uint32_t* hashes, const uint8_t* local_slots,
                      uint32_t* group_ids, swiss_util::TempVectorStack* temp_stack,
                      const EqualImpl& equal_impl, const AppendImpl& append_impl,
                      void* callback_ctx);

  // Several threads can fill one table. Each of them first makes a table of its own for the keys whose hashes
  // begin with the same `bits` bits, the number of the part. There, a key has its hash without these bits. Then
  // this table is made with room for all groups, and each part goes into the range of blocks that belongs to
  // it. What does not fit there is left for one thread to insert at the end. Such a table cannot grow. So it is made loose at once
  // if that takes at most `most_bytes`.
  struct Overflow { uint32_t group, hash; };
  void init_for_merge(uint32_t groups, int bits, uint64_t most_bytes);
  void merge_part(const SwissTable& source, uint32_t part, int bits, uint32_t first_group,
                  std::pmr::vector<Overflow>& overflow);
  void insert_overflow(const std::pmr::vector<Overflow>& overflow);

  static constexpr int kMiniBatchLength = 1024;

  uint32_t num_inserted() const { return num_inserted_; }

  int log_blocks() const { return log_blocks_; }

  void num_inserted(uint32_t i) { num_inserted_ = i; }

  // Padding after the final block allows a full load even for the
  // last compact ID. The mask discards bytes from the following slot.
  static uint32_t extract_group_id(const uint8_t* block_ptr, int local_slot,
                                   int num_group_id_bits, uint32_t group_id_mask) {
    assert(group_id_mask_from_num_groupid_bits(num_group_id_bits) == group_id_mask);
    const auto* id = block_ptr + bytes_status_in_block_ + local_slot * (num_group_id_bits / 8);
    return swiss_util::SafeLoadAs<uint32_t>(id) & group_id_mask;
  }

  inline void insert_into_empty_slot(uint32_t global_slot_id, uint32_t hash,
                                     uint32_t group_id);

  static uint32_t block_id_from_hash(uint32_t hash, int log_blocks) {
    return hash >> (bits_hash_ - log_blocks);
  }

  static uint32_t global_slot_id(uint32_t block_id, uint32_t local_slot_id) {
    return block_id * kSlotsPerBlock + local_slot_id;
  }

  static int num_groupid_bits_from_log_blocks(int log_blocks) {
    assert(log_blocks >= 0);
    int required_bits = log_blocks + kLogSlotsPerBlock;
    assert(required_bits <= 32);
    // Eight 24-bit IDs and the control word fit in 32 bytes.
    return ((required_bits + 7) / 8) * 8;
  }

  static int num_block_bytes_from_num_groupid_bits(int num_groupid_bits) {
    return num_groupid_bits + bytes_status_in_block_;
  }

  static uint32_t group_id_mask_from_num_groupid_bits(int num_groupid_bits) {
    // num_groupid_bits could be 32, so using 64-bit shifting.
    return static_cast<uint32_t>((1ULL << num_groupid_bits) - 1ULL);
  }

  const uint8_t* block_data(uint32_t block_id, int num_block_bytes) const {
    return block_data(reinterpret_cast<const uint8_t*>(blocks_.data()), block_id, num_block_bytes);
  }

  uint8_t* mutable_block_data(uint32_t block_id, int num_block_bytes) {
    return mutable_block_data(reinterpret_cast<uint8_t*>(blocks_.data()), block_id, num_block_bytes);
  }

  static constexpr int kSlotsPerBlock = 8;

  // Use 32-bit hash for now
  static constexpr int bits_hash_ = 32;

 private:
  static const uint8_t* block_data(const uint8_t* blocks, uint32_t block_id,
                                   int num_block_bytes) {
    return blocks + static_cast<int64_t>(block_id) * num_block_bytes;
  }

  static uint8_t* mutable_block_data(uint8_t* blocks, uint32_t block_id,
                                     int num_block_bytes) {
    return blocks + static_cast<int64_t>(block_id) * num_block_bytes;
  }

  // Lookup helpers

  /// \brief Scan bytes in block in reverse and stop as soon
  /// as a position of interest is found.
  ///
  /// Positions of interest:
  /// a) slot with a matching stamp is encountered,
  /// b) first empty slot is encountered,
  /// c) we reach the end of the block.
  ///
  /// Optionally an index of the first slot to start the search from can be specified.
  /// In this case slots before it will be ignored.
  ///
  /// \param[in] block 8 byte block of hash table
  /// \param[in] stamp 7 bits of hash used as a stamp
  /// \param[in] start_slot Index of the first slot in the block to start search from.  We
  ///            assume that this index always points to a non-empty slot, equivalently
  ///            that it comes before any empty slots.  (Used only by one template
  ///            variant.)
  /// \param[out] out_slot index corresponding to the discovered position of interest (8
  ///            represents end of block).
  /// \param[out] out_match_found an integer flag (0 or 1) indicating if we reached an
  /// empty slot (0) or not (1). Therefore 1 can mean that either actual match was found
  /// (case a) above) or we reached the end of full block (case b) above).
  ///
  template <bool use_start_slot>
  inline void search_block(uint64_t block, int stamp, int start_slot, int* out_slot,
                           int* out_match_found) const;

  void extract_group_ids(const int num_keys, const uint16_t* optional_selection,
                         const uint32_t* hashes, const uint8_t* local_slots,
                         uint32_t* out_group_ids) const;

  static constexpr int kLogSlotsPerBlock = 3;
  static constexpr int kMaxLocalSlot = kSlotsPerBlock - 1;
  static constexpr uint32_t kLocalSlotMask = (1U << kLogSlotsPerBlock) - 1U;

  static int64_t num_slots_from_log_blocks(int log_blocks) {
    return 1LL << (log_blocks + kLogSlotsPerBlock);
  }

  static int64_t num_bytes_total_blocks(int num_block_bytes, int log_blocks) {
    return (static_cast<int64_t>(num_block_bytes) << log_blocks) + padding_;
  }

  static int64_t num_groups_for_resize(int log_blocks);
  // With seven eighths of the slots used, as just before a table grows, six of ten blocks are full, and a search for a key that is not
  // there goes through four blocks on average. With five eighths, it mostly ends in the first one.
  static bool crowded(uint32_t groups, int log_blocks) { return 8 * uint64_t{groups} > 5 * static_cast<uint64_t>(num_slots_from_log_blocks(log_blocks)); }
  static uint64_t bytes_for(int log_blocks) {
    return num_bytes_total_blocks(num_block_bytes_from_num_groupid_bits(num_groupid_bits_from_log_blocks(log_blocks)), log_blocks);
  }

  inline uint32_t wrap_global_slot_id(uint32_t global_slot_id) const;

  uint32_t first_slot(uint32_t hash) const {
    return global_slot_id((hash >> bits_shift_for_block_and_stamp_) >> bits_shift_for_block_, 0);
  }
  // How far a slot is from the first one of a key's block. A search may start earlier than it could, so 255 is enough.
  inline uint8_t skipped_slots(uint32_t hash, uint32_t slot) const;

  void init_slot_ids(const int num_keys, const uint16_t* selection,
                     const uint32_t* hashes, const uint8_t* local_slots,
                     const uint8_t* match_bitvector, uint32_t* out_slot_ids) const;

  void init_slot_ids_for_new_keys(uint32_t num_ids, const uint16_t* ids,
                                  const uint32_t* hashes, const uint8_t* local_slots, uint32_t* slot_ids) const;

  // Quickly filter out keys that have no matches based only on hash value and the
  // corresponding starting 64-bit block of slot status bytes. May return false positives.
  //
  void early_filter_imp(const int num_keys, const uint32_t* hashes,
                        uint8_t* out_match_bitvector, uint8_t* out_local_slots) const;

  int early_filter_imp_avx2_x8(int num_hashes, const uint32_t* hashes,
                              uint8_t* out_match_bitvector, uint8_t* out_local_slots) const;

  void run_comparisons(int num_keys, const uint16_t* selection,
                       const uint32_t* groupids, int* out_num_not_equal,
                       uint16_t* out_not_equal_selection, const EqualImpl& equal_impl,
                       void* callback_ctx) const;

  inline bool find_next_stamp_match(const uint32_t hash, const uint32_t in_slot_id,
                                    uint32_t* out_slot_id, uint32_t* out_group_id) const;

  // Slow processing of input keys in the most generic case.
  // Handles inserting new keys.
  // Preexisting keys will be handled correctly, although the intended use is for this
  // call to follow a call to find() method, which would only pass on new keys that were
  // not present in the hash table.
  //
  void map_new_keys_helper(const uint32_t* hashes, uint32_t* inout_num_selected,
                             uint16_t* inout_selection, bool* out_need_resize,
                             uint32_t* out_group_ids, uint32_t* out_next_slot_ids,
                             swiss_util::TempVectorStack* temp_stack,
                             const EqualImpl& equal_impl, const AppendImpl& append_impl,
                             void* callback_ctx);

  int next_size(int log_blocks) const;  // After the one with so many blocks, when it is full.
  void grow_when_full();
  void grow(int log_blocks);
  // False if there is no empty slot from the block of the hash up to `last_block`. With the number of blocks as
  // `last_block`, the search goes on at the first one.
  bool insert_new_group(uint32_t group, uint32_t hash, uint32_t last_block);

  // When log_blocks is greater than 25, there will be overlapping bits between block id
  // and stamp within a 32-bit hash value. So we must check if this is the case when
  // right shifting a hash value to retrieve block id and stamp. The following two
  // functions derive the number of bits to right shift from the given log_blocks.
  static int ComputeBitsShiftForBlockAndStamp(int log_blocks) {
    if ((log_blocks + bits_stamp_ > bits_hash_)) {
      return 0;
    }
    return bits_hash_ - log_blocks - bits_stamp_;
  }
  static int ComputeBitsShiftForBlock(int log_blocks) {
    if ((log_blocks + bits_stamp_ > bits_hash_)) {
      return bits_hash_ - log_blocks;
    }
    return bits_stamp_;
  }

  static constexpr int bytes_status_in_block_ = 8;

  // Number of hash bits stored in slots in a block.
  // The highest bits of hash determine block id.
  // The next set of highest bits is a "stamp" stored in a slot in a block.
  static constexpr int bits_stamp_ = 7;

  // Padding bytes added at the end of buffers for ease of SIMD access
  static constexpr int padding_ = 64;

  // Base 2 log of the number of blocks
  int log_blocks_ = 0;
  // The following two variables are derived from log_blocks_ as log_blocks_ changes, and
  // used in tight loops to avoid calling the ComputeXXX functions (introducing a
  // branching on whether log_blocks_ + bits_stamp_ > bits_hash_).
  int bits_shift_for_block_and_stamp_ = ComputeBitsShiftForBlockAndStamp(log_blocks_);
  int bits_shift_for_block_ = ComputeBitsShiftForBlock(log_blocks_);
  uint64_t spare_bytes_ = 0;  // See share().
  bool mostly_new_ = false;   // Whether most rows of the last batch started a group. See map().
  // Number of keys inserted into hash table
  uint32_t num_inserted_ = 0;

  // Data for blocks.
  // Each block has 8 status bytes for 8 slots, followed by 8 bit packed group ids for
  // these slots. In 8B status word, the order of bytes is reversed. Group ids are in
  // normal order. There is 64B padding at the end.
  //
  // 0 byte - 7 bucket | 1. byte - 6 bucket | ...
  // ---------------------------------------------------
  // |     Empty bit*   |    Empty bit       |
  // ---------------------------------------------------
  // |   7-bit hash    |    7-bit hash      |
  // ---------------------------------------------------
  // * Empty bucket has value 0x80. Non-empty bucket has highest bit set to 0.
  //
  std::pmr::vector<uint64_t> blocks_;

  // Only growth needs the full hashes. Keep them in dense group ID order
  // so growing the lookup need not copy or overallocate the hashes.
  static constexpr size_t kHashesPerPage = 16384;
  std::pmr::vector<std::pmr::vector<uint32_t>> hashes_;

};

void SwissTable::insert_into_empty_slot(uint32_t global_slot_id, uint32_t hash,
                                        uint32_t group_id) {
  const int num_groupid_bits = num_groupid_bits_from_log_blocks(log_blocks_);

  const int num_block_bytes = num_block_bytes_from_num_groupid_bits(num_groupid_bits);
  constexpr uint32_t stamp_mask = 0x7f;

  int start_slot = (global_slot_id & kLocalSlotMask);
  int stamp = (hash >> bits_shift_for_block_and_stamp_) & stamp_mask;
  uint32_t block_id = global_slot_id >> kLogSlotsPerBlock;
  uint8_t* blockbase = mutable_block_data(block_id, num_block_bytes);

  blockbase[kMaxLocalSlot - start_slot] = static_cast<uint8_t>(stamp);
  // Store exactly this ID. In particular the eighth three-byte ID
  // ends immediately before the next block's control word.
  auto* dst = blockbase + bytes_status_in_block_ + start_slot * (num_groupid_bits / 8);
  switch (num_groupid_bits) {
    case 8: *dst = static_cast<uint8_t>(group_id); break;
    case 16: swiss_util::SafeStore(dst, static_cast<uint16_t>(group_id)); break;
    case 24: std::memcpy(dst, &group_id, 3); break;
    case 32: swiss_util::SafeStore(dst, group_id); break;
    default: assert(false);
  }
}

}  // namespace quixote::detail
