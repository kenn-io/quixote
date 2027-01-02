// SPDX-License-Identifier: MIT
#include "distinct_parts.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <cassert>
#include <cstring>
#include <new>
#include <utility>

#include "quixote/error.h"

namespace quixote::detail {
namespace {
constexpr size_t kSlabBytes = 1 << 20, kFirstTextBytes = 64 << 10;

struct Number {
  int64_t value;
  uint64_t Hash() const { return HashNumber(static_cast<uint64_t>(value)); }
  bool Equals(const Number& other) const { return value == other.value; }
};
}  // namespace

DistinctParts::DistinctParts(std::pmr::memory_resource* resource, std::shared_ptr<QueryBudget> budget, Kind kind, bool missing_keys,
                             size_t contexts, size_t partitions, size_t block_rows, size_t pass_rows)
    : resource_(resource), budget_(std::move(budget)), kind_(kind), block_rows_(block_rows), pass_rows_(pass_rows), hashed_(partitions),
      bits_(static_cast<unsigned>(std::countr_zero(partitions))), scouts_(std::max<size_t>(1, partitions / 32)), parts_(resource),
      contexts_(resource), slabs_(resource), spare_(resource) {
  assert(std::has_single_bit(partitions) && partitions > 4 && partitions <= kMostPartitions && block_rows <= kDistinctBlockRows);
  for (size_t p = 0; p < partitions + (missing_keys ? partitions >> kMissingKeyBits : 0); ++p) parts_.emplace_back(resource);
  for (size_t c = 0; c < contexts; ++c) contexts_.emplace_back(resource);
}

DistinctParts::~DistinctParts() {
  for (auto& c : contexts_) {
    for (auto& block : c.pass) LeaveTexts(block);
    for (size_t p = 0; p < c.first_texts.size(); ++p) {
      if (!c.cursors[p].end) continue;
      Block block{nullptr, 0, c.first_texts[p], c.text ? c.text->number : 0};
      LeaveTexts(block);
    }
    if (c.text) Leave(c.text);
  }
  for (auto& part : parts_) {
    for (auto* blocks : {&part.waiting, &part.kept}) for (auto& block : *blocks) LeaveTexts(block);
    for (auto* text : part.kept_texts) Free(text);
  }
  for (const auto& slab : slabs_) resource_->deallocate(slab.memory, slab.bytes, alignof(int64_t));
}

// --- Memory ---

int64_t* DistinctParts::NewBlock(Context& c) {
  if (c.free.empty() && spares_.load(std::memory_order_relaxed)) {
    std::lock_guard lock(slabs_mutex_);
    const size_t taken = std::min<size_t>(spare_.size(), 32);
    c.free.append(spare_.end() - taken, taken);
    spare_.resize(spare_.size() - taken);
    spares_.store(spare_.size(), std::memory_order_relaxed);
  }
  if (c.free.empty()) {
    const size_t blocks = SlabBlocks();
    c.free.reserve(blocks);
    const Slab slab{resource_->allocate(blocks * BlockBytes(), alignof(int64_t)), blocks * BlockBytes()};
    try {
      std::lock_guard lock(slabs_mutex_);
      slabs_.push_back(slab);
    } catch (...) {
      resource_->deallocate(slab.memory, slab.bytes, alignof(int64_t));
      throw;
    }
    for (size_t b = blocks; b--;) c.free.push_back(static_cast<int64_t*>(slab.memory) + b * block_rows_ * words());
  }
  auto* const block = c.free.back();
  c.free.resize(c.free.size() - 1);
  return block;
}

size_t DistinctParts::SlabBlocks() const { return std::clamp(hashed_ / 2, size_t{1}, std::max<size_t>(1, kSlabBytes / BlockBytes())); }

DistinctParts::TextBlock* DistinctParts::NewTextBlock(size_t bytes) {
  const size_t size = sizeof(TextBlock) + bytes;
  auto* const block = new (resource_->allocate(size, alignof(TextBlock))) TextBlock;
  block->size = size;
  block->used = sizeof(TextBlock);
  text_bytes_.fetch_add(size, std::memory_order_relaxed);
  return block;
}

void DistinctParts::Free(TextBlock* block) {
  text_bytes_.fetch_sub(block->size, std::memory_order_relaxed);
  const size_t size = block->size;
  block->~TextBlock();
  resource_->deallocate(block, size, alignof(TextBlock));
}

void DistinctParts::Leave(TextBlock* block) {
  if (block->users.fetch_sub(1, std::memory_order_acq_rel) == 1) Free(block);
}

void DistinctParts::LeaveTexts(Block& block) {
  // The context that fills the last one can add another behind it at any time.
  for (auto* text = std::exchange(block.first_text, nullptr); text;) {
    auto* const next = text->number == block.last_text ? nullptr : text->next;
    Leave(text);
    text = next;
  }
}

// The rows of this block no longer hold the common blocks, which have the texts of all partitions. But if they are long, and the copy is not small
// beside what is free, they stay there: nobody has asked for its memory.
void DistinctParts::TakeTextsAlong(Block& block) {
  const std::span texts(reinterpret_cast<Text*>(block.rows), block.count);
  size_t bytes = 0;
  for (const auto& text : texts) bytes += sizeof(uint32_t) + text.View().size();
  if (bytes > budget_->state()->Room() / 16 / contexts_.size()) return;
  auto* const own = NewTextBlock(bytes);
  own->users.store(1, std::memory_order_relaxed);
  for (auto& text : texts) text.bytes = Write(*own, text.View());
  LeaveTexts(block);
  block.first_text = own;
  block.last_text = own->number;
}

uint64_t DistinctParts::UnkeptTextBytes() const {
  const auto texts = text_bytes_.load(std::memory_order_relaxed);
  return texts - std::min(texts, kept_text_bytes_.load(std::memory_order_relaxed));
}

bool DistinctParts::AnyIsBusy() const {
  return std::ranges::any_of(parts_, [](const Part& part) { return part.busy.load(std::memory_order_acquire); });
}

const char* DistinctParts::Write(TextBlock& block, std::string_view text) {
  const auto length = static_cast<uint32_t>(text.size());
  auto* const to = reinterpret_cast<char*>(&block) + block.used;
  std::memcpy(to, &length, sizeof(length));
  if (length) std::memcpy(to + sizeof(length), text.data(), length);
  block.used += sizeof(length) + length;
  return to + sizeof(length);
}

// Of the block of a context with this number.
size_t DistinctParts::TextBlockBytes(uint64_t number) { return std::min(kFirstTextBytes << std::min<uint64_t>(number / 4, 4), kMostTextBytes); }

size_t DistinctParts::NextTextBlockBytes(size_t context, size_t others) const {
  const auto* const last = contexts_[context].text;
  return TextBlockBytes((last ? last->number + 1 : 0) + others);
}

const char* DistinctParts::CopyText(Context& c, std::string_view text) {
  const size_t needed = sizeof(uint32_t) + text.size();
  if (!c.text || c.text->size - c.text->used < needed) {
    const auto number = c.text ? c.text->number + 1 : 0;
    auto* const next = NewTextBlock(std::max(needed, TextBlockBytes(number) - sizeof(TextBlock)));
    c.longest = std::max(c.longest, needed);
    next->number = number;
    // This context, and the texts of all blocks that it has begun can go on here.
    next->users.store(1 + c.started, std::memory_order_relaxed);
    if (auto* const last = std::exchange(c.text, next)) {
      last->next = next;
      Leave(last);
    } else {
      for (size_t p = 0; p < c.cursors.size(); ++p) if (c.cursors[p].end) c.first_texts[p] = next;
    }
  }
  return Write(*c.text, text);
}

// --- Rows on their way to a partition ---

void DistinctParts::Start(Context& c, size_t part) {
  auto* const rows = NewBlock(c);
  c.cursors[part] = {rows, rows + block_rows_ * words()};
  ++c.started;
  if (kind_ == Kind::Text && (c.first_texts[part] = c.text)) c.text->users.fetch_add(1, std::memory_order_relaxed);
}

void DistinctParts::Send(Context& c, size_t p, bool may_pass) {
  auto& part = parts_[p];
  auto& cursor = c.cursors[p];
  Block block{cursor.end - block_rows_ * words(), 0};
  block.count = static_cast<uint32_t>(static_cast<size_t>(cursor.next - block.rows) / words());
  if (kind_ == Kind::Text && c.text) {
    block.first_text = c.first_texts[p];
    block.last_text = c.text->number;
    // The system can stop a thread in the middle of a pass. Until it goes on, the rows that wait for it would hold all texts that come meanwhile.
    if (block.count && part.busy.load(std::memory_order_relaxed) && UnkeptTextBytes() >= budget_->state()->Room() / 8) {
      TakeTextsAlong(block);
      c.first_texts[p] = block.first_text;  // If the next step throws, this context still has the rows, and adds no more.
    }
  }
  size_t waiting = 0;
  {
    std::lock_guard lock(part.mutex);
    part.waiting.push_back(block);  // If this throws, the context still has the block.
    waiting = part.waiting_rows.fetch_add(block.count, std::memory_order_relaxed) + block.count;
    part.seen_rows.fetch_add(block.count, std::memory_order_relaxed);
  }
  cursor = {};
  --c.started;
  waiting_bytes_.fetch_add(block.count * RowBytes(kind_), std::memory_order_relaxed);
  if (may_pass && IsDue(p, waiting)) MakePass(c, p);
}

template <class Row, bool kFilter>
size_t DistinctParts::AddRows(Context& c, size_t count, size_t first_part, unsigned bits, auto row_at) {
  if (c.cursors.empty()) {
    c.cursors.resize(parts_.size());
    if (kind_ == Kind::Text) c.first_texts.resize(parts_.size());
  }
  auto* const cursors = c.cursors.data() + first_part;
  const unsigned shift = 64 - bits;
  auto* const seen = reinterpret_cast<Row*>(c.seen.words.data());
  size_t hits = 0;
  for (size_t i = 0; i < count; ++i) {
    const Row row = row_at(i);
    const uint64_t hash = row.Hash();
    bool again = false;
    if constexpr (kFilter) {
      auto& slot = seen[hash % (Seen::kBytes / sizeof(Row))];
      again = slot.Equals(row);
      slot = row;
      hits += again;
    }
    auto& cursor = cursors[hash >> shift];
    if (cursor.next == cursor.end) {
      const size_t part = first_part + (hash >> shift);
      if (cursor.end) Send(c, part, true);
      Start(c, part);
    }
    std::memcpy(cursor.next, &row, sizeof(row));
    cursor.next += again ? 0 : sizeof(row) / sizeof(int64_t);
  }
  return hits;
}

template <class Row>
void DistinctParts::AddFiltered(Context& c, size_t count, auto row_at) {
  auto& seen = c.seen;
  if (!seen.on && seen.wait) {
    --seen.wait;
    AddRows<Row, false>(c, count, 0, bits_, row_at);
    return;
  }
  seen.on = true;
  if (seen.words.empty()) {
    seen.words.resize(Seen::kBytes / sizeof(int64_t));
    // A slot without a row looks as if it had seen one of zeros. So the slot for that gets a row that belongs to another one.
    constexpr size_t slots = Seen::kBytes / sizeof(Row);
    Row other{};
    const auto slot = other.Hash() % slots;
    auto* const word = reinterpret_cast<int64_t*>(&other);
    do ++*word;
    while (other.Hash() % slots == slot);
    std::memcpy(seen.words.data() + slot * sizeof(Row) / sizeof(int64_t), &other, sizeof(other));
  }
  seen.hits += AddRows<Row, true>(c, count, 0, bits_, row_at);
  seen.rows += count;
  if (seen.rows < 8192) return;
  if (seen.hits * 16 < seen.rows) {
    seen.on = false;
    seen.wait = seen.backoff = std::min<size_t>(2 * seen.backoff, 1024);
  } else {
    seen.backoff = 8;
  }
  seen.rows = seen.hits = 0;
}

void DistinctParts::AddNumbers(size_t context, std::span<const int64_t> numbers) {
  AddFiltered<Number>(contexts_[context], numbers.size(), [&](size_t i) { return Number{numbers[i]}; });
}

void DistinctParts::AddPairs(size_t context, std::span<const int64_t> keys, std::span<const int64_t> values) {
  AddFiltered<Pair>(contexts_[context], keys.size(), [&](size_t i) { return Pair{keys[i], values[i]}; });
}

void DistinctParts::AddWithoutKey(size_t context, std::span<const int64_t> values) {
  AddRows<Pair, false>(contexts_[context], values.size(), hashed_, bits_ - kMissingKeyBits, [&](size_t i) { return Pair{0, values[i]}; });
}

void DistinctParts::AddTexts(size_t context, std::span<const std::string_view> texts, std::span<const uint64_t> hashes) {
  auto& c = contexts_[context];
  if (c.cursors.empty()) {
    c.cursors.resize(parts_.size());
    c.first_texts.resize(parts_.size());
  }
  for (size_t i = 0; i < texts.size(); ++i) {
    const size_t part = hashes[i] >> (64 - bits_);
    auto& cursor = c.cursors[part];
    if (cursor.next == cursor.end) {
      if (cursor.end) Send(c, part, true);
      Start(c, part);
    }
    const Text row{hashes[i], CopyText(c, texts[i])};
    std::memcpy(cursor.next, &row, sizeof(row));
    cursor.next += sizeof(row) / sizeof(int64_t);
  }
}

void DistinctParts::Flush(size_t context) {
  auto& c = contexts_[context];
  for (size_t p = 0; p < c.cursors.size(); ++p) if (c.cursors[p].end) Send(c, p, false);
  if (auto* const text = std::exchange(c.text, nullptr)) Leave(text);
}

uint64_t DistinctParts::GrowthBytes(size_t context, size_t rows, uint64_t text_bytes) const {
  const auto& c = contexts_[context];
  // The hash divides the rows evenly, so each partition gets hardly more than this. Some blocks have no room for that.
  const double even = static_cast<double>(rows) / static_cast<double>(hashed_);
  const auto share = static_cast<ptrdiff_t>(std::min(even + 4 * std::sqrt(even) + 8, static_cast<double>(rows)) * static_cast<double>(words()));
  size_t needed = rows / block_rows_ + 1;
  if (c.cursors.empty()) needed += std::min(parts_.size(), rows);
  for (const auto& cursor : c.cursors) needed += cursor.end - cursor.next < share;
  const size_t slab = SlabBlocks();
  uint64_t bytes = needed > c.free.size() ? (needed - c.free.size() + slab - 1) / slab * slab * BlockBytes() : 0;
  if (kind_ == Kind::Text && rows) {
    text_bytes += rows * sizeof(uint32_t);
    // The end of a block stays empty if the next text does not fit there. But two blocks in a row have more texts than one has room for.
    const auto used = [&](size_t block) { return block - std::min(block, c.longest); };
    if (c.text) text_bytes -= std::min<uint64_t>(text_bytes, used(c.text->size - c.text->used));
    for (uint64_t number = c.text ? c.text->number + 1 : 0; text_bytes; ++number) {
      const auto block = std::max(TextBlockBytes(number) - sizeof(TextBlock), c.longest), room = std::max(used(block), block / 2);
      const uint64_t blocks = TextBlockBytes(number) < kMostTextBytes ? 1 : (text_bytes + room - 1) / room;  // The others have the same size.
      bytes += blocks * (sizeof(TextBlock) + block);
      text_bytes -= std::min<uint64_t>(text_bytes, blocks * room);
    }
  }
  return bytes;
}

uint64_t DistinctParts::RowCount() const {
  uint64_t rows = 0;
  for (const auto& part : parts_) rows += part.waiting_rows.load(std::memory_order_relaxed) + part.kept_rows.load(std::memory_order_relaxed);
  for (const auto& c : contexts_)
    for (const auto& cursor : c.cursors) if (cursor.end) rows += block_rows_ - static_cast<size_t>(cursor.end - cursor.next) / words();
  return rows;
}

// --- Passes ---

// A pass adds all rows that are kept to a lookup again, and what it saves are the repeats among those that wait. So it is worth it
// once there are about as many of these. Nobody sees repeats before a pass, but the hash divides all rows evenly. So some
// partitions are scouts, which make their passes early, and what they find is true for all.
bool DistinctParts::IsDue(size_t p, size_t waiting) {
  if (!waiting) return false;
  const size_t kept = KeptRows(p), share = Share(p);
  if (p < scouts_ && waiting >= std::max(pass_rows_ / 2, kept / (share > 1 ? share : 2))) return true;
  if (TextsPileUp(p, waiting)) return true;
  if (waiting < pass_rows_) return false;
  const auto round = round_.load(std::memory_order_relaxed);
  if (parts_[p].round.load(std::memory_order_relaxed) != round) return true;
  const size_t all = DifferentRows(p);
  if (!all) return waiting >= 4 * pass_rows_;
  if (waiting >= all - kept + all / share) {
    if (kind_ == Kind::Text) round_.store(round + 1, std::memory_order_relaxed);
    return true;
  }
  return waiting >= kept / 2 && waiting_bytes_.load(std::memory_order_relaxed) + text_bytes_.load(std::memory_order_relaxed) >= budget_->state()->Room() / 8;
}

// Whether the rows that wait take much of the memory with their texts. Then a pass is worth it also for few of them. To look at all that
// is kept once more costs far less than the disk.
bool DistinctParts::TextsPileUp(size_t p, size_t waiting) const {
  return kind_ == Kind::Text && waiting >= std::max(block_rows_, KeptRows(p) / 8) &&
      waiting_bytes_.load(std::memory_order_relaxed) + UnkeptTextBytes() >= budget_->state()->Room() / 4;
}

// One repeat for so many different rows makes a pass worth it. A pass looks at all that is kept, and the end does that once more, where all contexts
// share the work evenly. So a pass only saves memory, and for short texts that takes one repeat for each, as for numbers. Long texts take more of it,
// but a pass reads just the hashes of those that are kept. The first one copies all texts, and if few repeat, it need not come.
size_t DistinctParts::Share(size_t p) const {
  if (kind_ != Kind::Text) return 1;
  const size_t share = std::clamp<size_t>(text_length_.load(std::memory_order_relaxed) / 64, 1, 8);
  return KeptRows(p) ? share : std::max<size_t>(1, share / 2);
}

// How many different rows a partition seems to have, with those that wait. Nothing knows that for rows without a key.
size_t DistinctParts::DifferentRows(size_t p) const {
  const size_t kept = KeptRows(p), scouted = scout_kept_.load(std::memory_order_relaxed);
  if (p >= hashed_ || !scouted) return kept;
  const auto since = static_cast<double>(parts_[p].seen_rows.load(std::memory_order_relaxed)) - static_cast<double>(scout_seen_.load(std::memory_order_relaxed));
  return std::max(kept, scouted + static_cast<size_t>(std::max(0.0, since) * scout_new_.load(std::memory_order_relaxed)));
}

// For so many a pass makes room at first.
size_t DistinctParts::ExpectedRows(size_t p, size_t waiting) const {
  const size_t kept = KeptRows(p), all = DifferentRows(p);
  return std::min(kept + waiting, all + all / 8 + waiting / 8 + kDistinctBlockRows);
}

template <class Use>
auto DistinctParts::WithLookup(Context& c, Use use) {
  switch (kind_) {
    case Kind::Number: return use(c.numbers, [](const Block& block) { return block.rows; });
    case Kind::Pair: return use(c.pairs, [](const Block& block) { return reinterpret_cast<Pair*>(block.rows); });
    default: return use(c.texts, [](const Block& block) { return reinterpret_cast<Text*>(block.rows); });
  }
}

// Begins a lookup of `room` rows with those that the partition keeps and the new ones of the first blocks of the pass.
void DistinctParts::Fill(Context& c, const Part& part, size_t blocks, size_t room) {
  WithLookup(c, [&](auto& lookup, auto rows) {
    lookup.Reset(room);
    for (const auto& block : part.kept) lookup.AddDifferent(rows(block), block.count);
    for (const auto& block : std::span(c.pass).first(blocks)) lookup.AddDifferent(rows(block), block.count);
  });
}

// Leaves the rows of a block that are new, after those of the blocks before it. `have` is the number of rows so far.
void DistinctParts::MakeDistinct(Context& c, const Part& part, size_t block, size_t& have, size_t most) {
  auto& rows = c.pass[block];
  const auto room = WithLookup(c, [](auto& lookup, auto) { return lookup.room(); });
  if (room < have + rows.count) Fill(c, part, block, std::max(have + rows.count, std::min(most, 2 * room)));
  rows.count = static_cast<uint32_t>(WithLookup(c, [&](auto& lookup, auto at) { return lookup.AddNew(at(rows), rows.count); }));
  have += rows.count;
}

void DistinctParts::MakePass(Context& c, size_t p) {
  auto& part = parts_[p];
  if ((room_ && room_->Refused()) || part.busy.exchange(true, std::memory_order_acquire)) return;
  // If this throws, the partition stays busy. Its rows can be anywhere then, and no other context may use them. The query fails
  // with that error.
  do {
    size_t waiting = 0;
    {
      std::lock_guard lock(part.mutex);
      c.pass.swap(part.waiting);
      waiting = part.waiting_rows.exchange(0, std::memory_order_relaxed);
    }
    const size_t before = KeptRows(p), most = before + waiting;
    size_t kept = before;
    const auto needed = LookupBytes(most), has = WithLookup(c, [](auto& lookup, auto) { return lookup.bytes(); });
    const auto room = room_ && needed > has ? room_->Take(*budget_->state(), needed - has) : std::optional<GrowthRoom::Taken>(std::in_place);
    if (!room) {
      std::lock_guard lock(part.mutex);
      part.waiting.insert(part.waiting.end(), c.pass.begin(), c.pass.end());
      part.waiting_rows.fetch_add(waiting, std::memory_order_relaxed);
      c.pass.clear();
      break;
    }
    waiting_bytes_.fetch_sub(waiting * RowBytes(kind_), std::memory_order_relaxed);
    part.round.store(round_.load(std::memory_order_relaxed), std::memory_order_relaxed);
    Fill(c, part, 0, ExpectedRows(p, waiting));
    for (size_t b = 0; b < c.pass.size(); ++b) MakeDistinct(c, part, b, kept, most);
    Keep(c, part);
    part.kept_rows.store(kept, std::memory_order_relaxed);
    if (p < scouts_ && waiting) {
      scout_seen_.store(part.seen_rows.load(std::memory_order_relaxed) - WaitingRows(p), std::memory_order_relaxed);
      scout_kept_.store(kept, std::memory_order_relaxed);
      scout_new_.store(static_cast<float>(kept - before) / static_cast<float>(waiting), std::memory_order_relaxed);
    }
  } while (IsDue(p, WaitingRows(p)));
  part.busy.store(false, std::memory_order_release);
}

// The blocks that are kept are full, but for the last one.
void DistinctParts::Keep(Context& c, Part& part) {
  if (kind_ == Kind::Text) {
    size_t bytes = 0;
    const auto each = [&](auto use) {
      for (const auto& block : c.pass) for (auto& text : std::span(reinterpret_cast<Text*>(block.rows), block.count)) use(text);
    };
    size_t count = 0;
    each([&](const Text& text) { bytes += sizeof(uint32_t) + text.View().size(), ++count; });
    const auto room = room_ && bytes ? room_->Take(*budget_->state(), sizeof(TextBlock) + bytes) : std::optional<GrowthRoom::Taken>(std::in_place);
    if (!room) {
      // Their texts stay where they are, and all goes to disk.
      part.kept.insert(part.kept.end(), c.pass.begin(), c.pass.end());
      c.pass.clear();
      return;
    }
    if (bytes) {
      text_length_.store(bytes / count, std::memory_order_relaxed);
      part.kept_texts.reserve(part.kept_texts.size() + 1);
      auto& texts = *part.kept_texts.emplace_back(NewTextBlock(bytes));
      kept_text_bytes_.fetch_add(texts.size, std::memory_order_relaxed);
      each([&](Text& text) { text.bytes = Write(texts, text.View()); });
    }
    for (auto& block : c.pass) LeaveTexts(block);
  }
  for (auto& block : c.pass) {
    size_t moved = 0;
    if (!part.kept.empty()) {
      auto& last = part.kept.back();
      moved = std::min<size_t>(block.count, block_rows_ - last.count);
      std::memcpy(last.rows + last.count * words(), block.rows, moved * RowBytes(kind_));
      last.count += static_cast<uint32_t>(moved);
    }
    block.count -= static_cast<uint32_t>(moved);
    if (block.count) {
      std::memmove(block.rows, block.rows + moved * words(), block.count * RowBytes(kind_));
      part.kept.push_back(block);
    } else {
      c.free.push_back(block.rows);
    }
  }
  c.pass.clear();
  // A context that makes more passes than others must not collect all blocks.
  if (const size_t most = parts_.size() + 64; c.free.size() > 2 * most) {
    std::lock_guard lock(slabs_mutex_);
    spare_.append(c.free.data() + most, c.free.size() - most);
    c.free.resize(most);
    spares_.store(spare_.size(), std::memory_order_relaxed);
  }
}

// --- The end ---

std::optional<DistinctParts::Rows> DistinctParts::FinishBlock(size_t context, Progress& at, size_t first, size_t count) {
  auto& c = contexts_[context];
  auto& part = parts_[first];
  if (!at.started) {
    at = {.rows = KeptRows(first), .most = KeptRows(first), .started = true};
    for (size_t p = first; p < first + count; ++p) {
      c.pass.insert(c.pass.end(), parts_[p].waiting.begin(), parts_[p].waiting.end());
      parts_[p].waiting.clear();
      at.most += WaitingRows(p);
    }
    if (!c.pass.empty()) Fill(c, part, 0, ExpectedRows(first, at.most - at.rows));
  }
  const bool without_key = first >= hashed_;
  const size_t next = at.block++;
  if (next < part.kept.size()) return Rows{part.kept[next].rows, part.kept[next].count, without_key};
  if (const size_t block = next - part.kept.size(); block < c.pass.size()) {
    MakeDistinct(c, part, block, at.rows, at.most);
    return Rows{c.pass[block].rows, c.pass[block].count, without_key};
  }
  for (auto& block : c.pass) LeaveTexts(block);
  c.pass.clear();
  at = {};
  return std::nullopt;
}

std::optional<DistinctParts::Rows> DistinctParts::NextToSpill() {
  auto& c = contexts_.front();
  for (; spill_part_ < parts_.size(); ++spill_part_, spill_ = {}) {
    auto& part = parts_[spill_part_];
    if (!spill_.started) {
      spill_.started = true;
      size_t kept = KeptRows(spill_part_);
      const size_t waiting = WaitingRows(spill_part_), most = kept + waiting;
      c.pass.swap(part.waiting);
      if (waiting && budget_->state()->Room() / 2 >= LookupBytes(most)) {
        Fill(c, part, 0, ExpectedRows(spill_part_, waiting));
        for (size_t b = 0; b < c.pass.size(); ++b) MakeDistinct(c, part, b, kept, most);
      }
      part.kept.insert(part.kept.end(), c.pass.begin(), c.pass.end());
      c.pass.clear();
    }
    while (spill_.block < part.kept.size()) {
      const auto& block = part.kept[spill_.block++];
      if (block.count) return Rows{block.rows, block.count, spill_part_ >= hashed_};
    }
  }
  return std::nullopt;
}

}  // namespace quixote::detail
