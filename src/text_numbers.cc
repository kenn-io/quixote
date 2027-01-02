// SPDX-License-Identifier: MIT
#include "text_numbers.h"

#include <algorithm>
#include <bit>
#include <cassert>
#include <cstring>
#include <new>
#include <utility>

#include "quixote/error.h"
#include "nested.h"
#include "string_ops_view.h"
#include "text_hash.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"

namespace quixote::detail {
namespace {
constexpr uint64_t kHashBits = ~uint64_t{UINT32_MAX};
// The numbers of a batch take at most 2/7 of its texts with their offsets. These are two bytes beside three characters.
bool FewBesideTexts(uint64_t numbers, uint64_t texts) { return 7 * numbers <= 2 * texts; }
}  // namespace

NumberedTexts::Store::Store(uint32_t texts, uint64_t bytes)
    : most_texts_(texts), most_bytes_(bytes), mask_(std::bit_ceil(uint64_t{texts} * 2) - 1), slots_(new std::atomic<uint64_t>[mask_ + 1]()),
      starts_(new int32_t[size_t{texts} + 1]), bytes_(new char[bytes]) {
  starts_[0] = 0;
}

uint32_t NumberedTexts::Store::Find(std::string_view text, uint64_t hash) const noexcept {
  for (auto at = hash & mask_;; at = (at + 1) & mask_) {
    const auto slot = slots_[at].load(std::memory_order_acquire);
    if (!slot) return kNone;
    if ((slot ^ hash) & kHashBits) continue;
    const auto number = static_cast<uint32_t>(slot) - 1;
    const auto begin = starts_[number], end = starts_[number + 1];
    if (std::string_view(bytes_.get() + begin, static_cast<size_t>(end - begin)) == text) return number;
  }
}

void NumberedTexts::Store::Add(std::string_view text, uint64_t hash, uint32_t number) noexcept {
  const auto begin = starts_[number];
  if (!text.empty()) std::memcpy(bytes_.get() + begin, text.data(), text.size());
  starts_[number + 1] = begin + static_cast<int32_t>(text.size());
  auto at = hash & mask_;
  while (slots_[at].load(std::memory_order_relaxed)) at = (at + 1) & mask_;
  slots_[at].store((hash & kHashBits) | (uint64_t{number} + 1), std::memory_order_release);
}

NumberedTexts::NumberedTexts(std::shared_ptr<MemoryLedger> ledger, uint64_t rows)
    : ledger_(std::move(ledger)), most_texts_(static_cast<uint32_t>(std::clamp<uint64_t>(rows / 2, 64, TextEntries::kMost))),
      most_bytes_(std::clamp<uint64_t>(rows, 1024, 64 << 20)) {
  ledger_->leftovers.Add(this, [](void* self) noexcept { static_cast<NumberedTexts*>(self)->GiveBack(); });
}
NumberedTexts::~NumberedTexts() {
  ledger_->leftovers.Remove(this);
  ledger_->leftovers.Return(counted_);
}

NumberedTexts::Known NumberedTexts::known() const {
  std::lock_guard lock(mutex_);
  return {store_, texts_};
}

bool NumberedTexts::IsClosed() const {
  std::lock_guard lock(mutex_);
  return closed_;
}

bool NumberedTexts::Grow(uint64_t more_bytes) {
  const auto texts = store_ ? store_->most_texts_ : 0;
  const auto bytes = store_ ? store_->most_bytes_ : 0;
  try {
    auto wider = std::make_shared<Store>(texts_ == texts ? std::min(most_texts_, std::max<uint32_t>(256, texts * 4)) : texts,
                                         bytes_ + more_bytes > bytes ? std::min(most_bytes_, std::max<uint64_t>(4096, (bytes_ + more_bytes) * 2)) : bytes);
    const auto takes = wider->Takes();
    if (!ledger_->TakeLeftovers(takes)) return false;
    for (uint32_t number = 0; number < texts_; ++number) {
      const auto begin = store_->starts_[number], end = store_->starts_[number + 1];
      const std::string_view text(store_->bytes_.get() + begin, static_cast<size_t>(end - begin));
      wider->Add(text, HashText64(text), number);
    }
    ledger_->leftovers.Return(std::exchange(counted_, takes));
    store_ = std::move(wider);
    return true;
  } catch (const std::bad_alloc&) {
    return false;
  }
}

NumberedTexts::Added NumberedTexts::Add(std::span<const New> texts, uint32_t* numbers) {
  std::fill_n(numbers, texts.size(), kNone);
  for (;;) {
    // At the start of a query all threads find the same texts. The first one adds them, and the others find them without the lock.
    const auto [store, count] = known();
    size_t missing = 0;
    for (size_t i = 0; i < texts.size(); ++i)
      if (numbers[i] == kNone && (!store || (numbers[i] = store->Find(texts[i].text, texts[i].hash)) == kNone)) ++missing;
    if (!missing) return Added::All;
    std::lock_guard lock(mutex_);
    if (texts_ != count) continue;
    for (size_t i = 0; i < texts.size(); ++i) {
      if (numbers[i] != kNone) continue;
      const auto& [text, hash] = texts[i];
      if (texts_ == most_texts_ || bytes_ + text.size() > most_bytes_) return Added::TooMany;
      if (closed_) return Added::NoMemory;
      if ((!store_ || texts_ == store_->most_texts_ || bytes_ + text.size() > store_->most_bytes_) && !Grow(text.size())) return Added::NoMemory;
      store_->Add(text, hash, numbers[i] = texts_++);
      bytes_ += text.size();
    }
    return Added::All;
  }
}

void NumberedTexts::GiveBack() noexcept {
  std::lock_guard lock(mutex_);
  closed_ = true;
  // A piece that a query reads right now stays, until somebody asks again.
  for (size_t i = pieces_.size(); i--;) {
    auto& piece = *pieces_[i];
    auto idle = NumberedPiece::kNone + 1;
    if (!piece.state_.compare_exchange_strong(idle, NumberedPiece::kBusy, std::memory_order_acq_rel)) continue;
    Drop(piece);
    piece.state_.store(NumberedPiece::kNone, std::memory_order_release);
  }
  if (pieces_.empty()) ledger_->leftovers.Return(std::exchange(counted_, 0));
}

void NumberedTexts::Drop(NumberedPiece& piece) noexcept {
  if (piece.place_ == NumberedPiece::kNowhere) return;
  ledger_->leftovers.Return(std::exchange(piece.bytes_, 0));
  piece.numbers_.reset();
  pieces_.back()->place_ = piece.place_;
  pieces_[piece.place_] = pieces_.back();
  pieces_.pop_back();
  piece.place_ = NumberedPiece::kNowhere;
}

NumberedPiece::Reading::Reading(NumberedPiece& piece) noexcept {
  auto state = piece.state_.load(std::memory_order_relaxed);
  while (state > kNone)
    if (piece.state_.compare_exchange_weak(state, state + 1, std::memory_order_acquire, std::memory_order_relaxed)) {
      piece_ = &piece;
      return;
    }
}
NumberedPiece::Reading::~Reading() { if (piece_) piece_->state_.fetch_sub(1, std::memory_order_release); }

bool NumberedPiece::Begin() noexcept {
  auto none = kNone;
  return state_.compare_exchange_strong(none, kBusy, std::memory_order_acquire, std::memory_order_relaxed);
}
std::shared_ptr<NumberedTexts> NumberedPiece::TextsOfColumn(std::shared_ptr<NumberedTexts> known, const std::shared_ptr<MemoryLedger>& ledger, uint64_t rows) {
  static std::mutex mutex;
  std::lock_guard lock(mutex);
  auto texts = of_column_.lock();
  if (texts && !texts->IsClosed()) return texts;
  texts = known && !known->IsClosed() ? std::move(known) : std::make_shared<NumberedTexts>(ledger, rows);
  of_column_ = texts;
  return texts;
}

NumberedPiece::~NumberedPiece() {
  if (!texts_) return;
  std::lock_guard lock(texts_->mutex_);
  texts_->Drop(*this);
}

void NumberedPiece::Keep(const std::shared_ptr<NumberedTexts>& texts, const uint32_t* numbers, uint64_t rows, uint32_t highest) {
  const uint8_t width = TextEntries::WidthFor(uint64_t{highest} + 1);
  const auto bytes = rows * width;
  std::unique_ptr<std::byte[]> narrow(new (std::nothrow) std::byte[bytes]);
  if (!narrow || !texts->ledger_->TakeLeftovers(bytes)) return GiveUp(false);
  const auto copy = [&]<class To>(To*) {
    for (uint64_t row = 0; row < rows; ++row) {
      const auto number = static_cast<To>(numbers[row]);
      std::memcpy(narrow.get() + row * sizeof(To), &number, sizeof(To));
    }
  };
  if (width == 1) copy(static_cast<uint8_t*>(nullptr));
  else copy(static_cast<uint16_t*>(nullptr));
  const auto before = std::exchange(texts_, texts);  // Goes after the lock.
  std::lock_guard lock(texts->mutex_);
  if (texts->closed_) {
    texts->ledger_->leftovers.Return(bytes);
    return GiveUp(false);
  }
  try {
    texts->pieces_.push_back(this);
  } catch (const std::bad_alloc&) {
    texts->ledger_->leftovers.Return(bytes);
    return GiveUp(false);
  }
  place_ = texts->pieces_.size() - 1;
  numbers_ = std::move(narrow);
  bytes_ = bytes, width_ = width, highest_ = highest;
  state_.store(kNone + 1, std::memory_order_release);
  CountsOfNumberedPieces().made.fetch_add(1, std::memory_order_relaxed);
}

NumberedPieceCounts& CountsOfNumberedPieces() {
  static NumberedPieceCounts counts;
  return counts;
}

ColumnNumbers::ColumnNumbers(const Table& table, size_t column, const std::shared_ptr<QueryBudget>& budget, size_t contexts)
    : budget_(budget), resource_(std::make_shared<BudgetResource>(budget)), column_(column), type_(table.schema().fields[column].type),
      table_rows_(table.num_rows()), contexts_(contexts), makers_(contexts) {}

std::unique_ptr<ColumnNumbers> ColumnNumbers::Of(const Table& table, size_t column, const std::shared_ptr<QueryBudget>& budget, size_t contexts, bool may_make) {
  constexpr uint64_t kFewestRows = 8192, kLeastForThread = 16 << 20;  // With less memory, a query may need what this takes.
  if (table.num_rows() < kFewestRows || !table.schema().fields[column].type.has_byte_offsets()) return {};
  const auto batches = table.batches();
  // The first one says whether the texts repeat.
  const auto* const first = FindPieceOf(batches.front(), column);
  if (first && first->IsHopeless()) return {};
  auto numbers = std::unique_ptr<ColumnNumbers>(new ColumnNumbers(table, column, budget, contexts));
  for (const auto& batch : batches) {
    if (HasTextEntries(Columns(batch)[column])) return {};
    auto* const piece = FindPieceOf(batch, column);
    if (!piece || numbers->are_there_) continue;
    const NumberedPiece::Reading reading(*piece);
    if (!reading) continue;
    numbers->are_there_ = true;
    numbers->texts_ = reading.texts();
  }
  if (may_make && budget->state()->limit / contexts >= kLeastForThread) {
    if (auto& piece = PieceOf(batches.front(), column); piece.IsWantedAgain()) {
      numbers->texts_ = piece.TextsOfColumn(std::move(numbers->texts_), budget->state()->ledger, table.num_rows());
      numbers->makes_ = true;
    }
  }
  if (!numbers->are_there_ && !numbers->makes_) return {};
  return numbers;
}

bool ColumnNumbers::FitsInMemory(uint64_t rows) const noexcept {
  // As PaysAsNumbers in batch.cc.
  const auto& memory = *budget_->state();
  return rows * sizeof(uint32_t) <= Share() && memory.Used() <= memory.limit / 2;
}

template <class Offset>
NumberedTexts::Added ColumnNumbers::Number(Maker& maker, const Column& texts, uint64_t rows, uint32_t* numbers) {
  constexpr uint32_t kFresh = uint32_t{1} << 31;  // in a number: its place in `fresh`
  const auto [store, count] = texts_->known();
  // Half of what the numbers leave is for the recent texts, and half for the new ones with their slots, which grow in steps.
  const auto share = (Share() - rows * sizeof(uint32_t)) / 2;
  const uint64_t most_recent = std::bit_floor(std::clamp<uint64_t>(share / sizeof(Maker::Recent), 1, 16384));
  const uint64_t most_fresh = share / (4 * sizeof(NumberedTexts::New));
  if (const auto wanted = std::min(most_recent, std::bit_ceil(std::max<uint64_t>(1024, uint64_t{count} * 4))); maker.recent.size() < wanted) {
    maker.recent.clear();
    maker.recent.resize(wanted);
  }
  maker.fresh.clear();
  const auto fresh_slots = [&](uint64_t size) {
    maker.slots.assign(size, 0);
    for (size_t i = 0; i < maker.fresh.size(); ++i) {
      auto at = maker.fresh[i].hash & (size - 1);
      while (maker.slots[at]) at = (at + 1) & (size - 1);
      maker.slots[at] = static_cast<uint32_t>(i) + 1;
    }
  };
  const auto* const starts = texts.offsets.data() + texts.offset * sizeof(Offset);
  const auto* const bytes = reinterpret_cast<const char*>(texts.values.data());
  const auto* const valid = texts.validity.size() ? reinterpret_cast<const uint8_t*>(texts.validity.data()) : nullptr;
  const uint64_t size_of_all = texts.values.size();
  auto* const recent = maker.recent.data();
  const uint64_t recent_mask = maker.recent.size() - 1;
  auto begin = static_cast<uint64_t>(LoadOffset<Offset>(starts, 0));
  for (uint64_t row = 0; row < rows; ++row) {
    const auto start = begin;
    begin = static_cast<uint64_t>(LoadOffset<Offset>(starts, row + 1));
    if (valid && !bits::GetBit(valid, texts.offset + row)) {
      numbers[row] = 0;
      continue;
    }
    const auto size = static_cast<size_t>(begin - start);
    const std::string_view text(bytes + start, size);
    Maker::Recent* place = nullptr;
    ShortText words;
    if (size <= ShortText::kMost) {
      words = start + ShortText::kMost <= size_of_all ? ShortText::ReadAll(bytes + start, size) : ShortText::Read(text);
      const auto product = static_cast<__uint128_t>(words.low ^ UINT64_C(0xa0761d6478bd642f) ^ size) * (words.high ^ UINT64_C(0xe7037ed1a0b428db));
      place = recent + ((static_cast<uint64_t>(product) ^ static_cast<uint64_t>(product >> 64)) & recent_mask);
      if (((place->text.low ^ words.low) | (place->text.high ^ words.high) | (place->size ^ size)) == 0 && place->number) {
        numbers[row] = place->number - 1;
        continue;
      }
    }
    const auto hash = HashText64(text);
    auto number = store ? store->Find(text, hash) : NumberedTexts::kNone;
    if (number == NumberedTexts::kNone) {
      if (maker.fresh.empty()) fresh_slots(256);
      const auto mask = maker.slots.size() - 1;
      auto at = hash & mask;
      for (; maker.slots[at]; at = (at + 1) & mask)
        if (const auto& known = maker.fresh[maker.slots[at] - 1]; known.hash == hash && known.text == text) break;
      if (!maker.slots[at]) {
        // If more than half of the texts are new, numbers save nothing.
        if (maker.fresh.size() >= std::max<uint64_t>(4096, row / 2 + 1024)) return NumberedTexts::Added::TooMany;
        if (maker.fresh.size() >= most_fresh) return NumberedTexts::Added::NoMemory;
        maker.fresh.push_back({text, hash});
        maker.slots[at] = static_cast<uint32_t>(maker.fresh.size());
        number = kFresh | (maker.slots[at] - 1);
        if (maker.fresh.size() * 2 > maker.slots.size()) fresh_slots(maker.slots.size() * 4);
      } else {
        number = kFresh | (maker.slots[at] - 1);
      }
    }
    numbers[row] = number;
    if (place) *place = {words, static_cast<uint32_t>(size), number + 1};
  }
  if (maker.fresh.empty()) return NumberedTexts::Added::All;
  maker.slots.resize(maker.fresh.size());
  const auto added = texts_->Add(maker.fresh, maker.slots.data());
  if (added != NumberedTexts::Added::All) {
    maker.recent.clear();
    return added;
  }
  for (uint64_t row = 0; row < rows; ++row) if (numbers[row] & kFresh) numbers[row] = maker.slots[numbers[row] & ~kFresh];
  for (auto& known : maker.recent)
    if (known.number && ((known.number - 1) & kFresh)) known.number = maker.slots[(known.number - 1) & ~kFresh] + 1;
  return added;
}

std::shared_ptr<const NestedColumns> ColumnNumbers::Entries(const std::shared_ptr<NumberedTexts>& texts, uint32_t highest) {
  std::lock_guard lock(mutex_);
  auto known = std::ranges::find(entries_, texts, [](const auto& entry) { return entry.first; });
  if (known == entries_.end()) known = entries_.insert(known, {texts, nullptr});
  auto& entries = known->second;
  if (entries && highest < entries->length) return entries;
  const auto [store, count] = texts->known();
  assert(highest < count);
  if (given_entries_ + count > Share() / sizeof(uint64_t)) return {};
  given_entries_ += count;
  const auto& ledger = budget_->state()->ledger;
  const auto view = [&](const auto* data, uint64_t length) { return Buffer::Import(ledger, std::const_pointer_cast<NumberedTexts::Store>(store), std::as_bytes(std::span(data, length))); };
  entries = NestedColumns::MakeDictionary(budget_, type_, count, Column(view(store->bytes(), static_cast<uint64_t>(store->starts()[count])), {}, 0, 0, view(store->starts(), count + 1), sizeof(int32_t)));
  auto& identity = *entries->dictionary_identity;
  identity.offsets_valid.store(true, std::memory_order_release);
  identity.unique = true;
  identity.identity_checked.store(true, std::memory_order_release);
  return entries;
}

std::optional<Column> ColumnNumbers::Read(const Batch& batch, size_t context) {
  try {
    return TryRead(batch, context);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    makes_.store(false, std::memory_order_relaxed);
    return {};
  }
}

std::optional<Column> ColumnNumbers::TryRead(const Batch& batch, size_t context) {
  const auto rows = batch.num_rows();
  if (!rows) return {};
  if (!FitsInMemory(rows)) {
    makers_[context].reset();
    return {};
  }
  const bool makes = makes_.load(std::memory_order_relaxed);
  auto* const piece = makes ? &PieceOf(batch, column_) : FindPieceOf(batch, column_);
  if (!piece) return {};
  const auto pays = [&](const NestedColumns& entries) { return TextEntries::Pays(entries.length, std::max(rows, table_rows_ / contexts_)); };
  const auto column = [&](MutableBuffer numbers, std::shared_ptr<const NestedColumns> entries) {
    Column out(std::move(numbers).Freeze());
    out.children = std::move(entries);
    return out;
  };
  const auto allocate = [&] { return MutableBuffer::Allocate(budget_, CheckedSize(rows, sizeof(uint32_t))); };
  if (const NumberedPiece::Reading reading(*piece); reading) {
    auto entries = Entries(reading.texts(), reading.highest());
    if (!entries || !pays(*entries)) return {};
    auto wide = allocate();
    auto* const out = reinterpret_cast<uint32_t*>(wide.data());
    const auto copy = [&]<class From>(From) {
      for (uint64_t row = 0; row < rows; ++row) {
        From number;
        std::memcpy(&number, reading.numbers() + row * sizeof(From), sizeof(From));
        out[row] = number;
      }
    };
    if (reading.width() == 1) copy(uint8_t{});
    else copy(uint16_t{});
    CountsOfNumberedPieces().read.fetch_add(1, std::memory_order_relaxed);
    return column(std::move(wide), std::move(entries));
  }
  if (!makes || !piece->Begin()) return {};
  struct Attempt {
    NumberedPiece* piece;
    ~Attempt() { if (piece) piece->GiveUp(false); }
  } attempt{piece};
  auto& maker = makers_[context];
  if (!maker) maker = std::make_unique<Maker>(resource_.get());
  auto wide = allocate();
  auto* const numbers = reinterpret_cast<uint32_t*>(wide.data());
  const auto& texts = Columns(batch)[column_];
  const auto added = texts.offset_width == 8 ? Number<int64_t>(*maker, texts, rows, numbers) : Number<int32_t>(*maker, texts, rows, numbers);
  if (added != NumberedTexts::Added::All) {
    makes_.store(false, std::memory_order_relaxed);
    if (added == NumberedTexts::Added::TooMany) std::exchange(attempt.piece, nullptr)->GiveUp(true);
    return {};
  }
  if (!texts_->known().texts) {  // All are NULL.
    std::exchange(attempt.piece, nullptr)->GiveUp(true);
    return {};
  }
  uint32_t highest = 0;
  for (uint64_t row = 0; row < rows; ++row) highest = std::max(highest, numbers[row]);
  auto entries = Entries(texts_, highest);
  // ColumnRangeBytes has one more for each row, which says if it is NULL.
  const auto text_bytes = ColumnRangeBytes(type_, texts, 0, rows) - rows;
  if (FewBesideTexts(TextEntries::WidthFor(uint64_t{highest} + 1) * rows, text_bytes)) std::exchange(attempt.piece, nullptr)->Keep(texts_, numbers, rows, highest);
  else std::exchange(attempt.piece, nullptr)->GiveUp(true);
  if (!entries || !pays(*entries)) return {};
  return column(std::move(wide), std::move(entries));
}
}  // namespace quixote::detail
