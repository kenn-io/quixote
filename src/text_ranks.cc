// SPDX-License-Identifier: MIT
#include "text_ranks.h"

#include <algorithm>
#include <ranges>
#include <unordered_map>

#include "utf8.h"

namespace quixote::detail {
namespace {
// To order an entry and to find its rank takes about as long as the ranks save for two rows. Some keys gain nothing, as no row gets
// to them, and then the time for this many is not worth noticing.
constexpr uint64_t kRowsForEntry = 16;
constexpr std::size_t kNone = SIZE_MAX;

// Eight rows at a time, because this goes through all batches in one step.
bool HasNoValues(const Column& column, uint64_t rows) {
  if (!rows) return true;
  if (!column.validity.size()) return false;
  const auto* bytes = reinterpret_cast<const uint8_t*>(column.validity.data());
  const auto begin = column.offset, last = begin + rows - 1;
  const auto first_mask = uint8_t(0xFF << begin % 8), last_mask = uint8_t(0xFF >> (7 - last % 8));
  if (begin / 8 == last / 8) return !(bytes[begin / 8] & first_mask & last_mask);
  return !(bytes[begin / 8] & first_mask) && !(bytes[last / 8] & last_mask) &&
         std::all_of(bytes + begin / 8 + 1, bytes + last / 8, [](uint8_t byte) { return !byte; });
}
}  // namespace

TextRanks::TextRanks(const std::shared_ptr<QueryBudget>& budget, std::span<const KeyOrder::Key> keys, std::span<const Batch> batches,
                     uint64_t rows, std::size_t quantum)
    : budget_(budget), resource_(budget), quantum_(std::max<std::size_t>(quantum, 1)), keys_(keys.begin(), keys.end()),
      dictionaries_(&resource_), numbers_(&resource_), starts_(&resource_), ranks_(&resource_), of_batch_(&resource_) {
  const auto most = std::min<uint64_t>(rows / kRowsForEntry, UINT32_MAX);
  // Batches of one source share their dictionary.
  std::pmr::unordered_map<const NestedColumns*, std::size_t> seen(&resource_);
  std::pmr::vector<std::size_t> taken(&resource_);      // The keys with ranks,
  std::pmr::vector<std::size_t> of_rows(&resource_);    // and for each of them the dictionary of each batch, or kNone.
  for (std::size_t k = 0; k < keys_.size(); ++k) {
    if (!keys_[k].type.has_byte_offsets()) continue;
    const auto dictionaries = dictionaries_.size(), entries = static_cast<std::size_t>(entries_), before = of_rows.size();
    bool fits = true;
    for (const auto& batch : batches) {
      const auto& column = Columns(batch)[keys_[k].column];
      const auto* texts = Dictionary(column);
      if (!texts) {
        // Without any text there is no dictionary, and nothing that needs a rank.
        if (!(fits = HasNoValues(column, batch.num_rows()))) break;
        of_rows.push_back(kNone);
        continue;
      }
      const auto [at, is_new] = seen.try_emplace(column.children.get(), dictionaries_.size());
      if (is_new) {
        const auto length = column.children->length;
        if (!(fits = length <= most - entries_ && EntriesAreValid(*column.children))) break;
        starts_.push_back(entries_);
        numbers_.push_back(dictionaries_.size());
        dictionaries_.push_back(MakeUncheckedBatch(budget_, Schema{{{"text", keys_[k].type, true, {}}}, {}}, length, {texts, 1}));
        entries_ += length;
      }
      of_rows.push_back(at->second);
    }
    if (fits) {
      taken.push_back(k);
      continue;
    }
    // This key keeps its texts.
    std::erase_if(seen, [&](const auto& item) { return item.second >= dictionaries; });
    dictionaries_.erase(dictionaries_.begin() + static_cast<std::ptrdiff_t>(dictionaries), dictionaries_.end());
    numbers_.resize(dictionaries), starts_.resize(dictionaries), of_rows.resize(before);
    entries_ = entries;
  }
  if (!entries_) return;
  ranks_.resize(entries_);
  of_batch_.reserve(of_rows.size());
  for (const auto d : of_rows) of_batch_.push_back(d == kNone ? nullptr : ranks_.data() + starts_[d]);
  for (std::size_t i = 0; i < taken.size(); ++i) keys_[taken[i]].ranks = std::span(of_batch_).subspan(i * batches.size(), batches.size());
}

KeyOrder::Status TextRanks::Step(bool parallel) {
  using Status = KeyOrder::Status;
  if (!order_) {
    const KeyOrder::Key text{0, Type::Utf8, false, false};
    order_.emplace(&resource_, std::span(&text, 1), dictionaries_, numbers_, quantum_);
  }
  if (!next_) {
    std::pmr::vector<SortRow> none(&resource_);
    if (const auto status = order_->Step(none, parallel); status != Status::Sorted) return status;
  }
  const auto text = [&](std::size_t i) {
    const auto entry = (*order_)[i];
    return StringAt(Columns(dictionaries_[entry.batch])[0], entry.row);
  };
  for (auto last = text(next_ - std::min<std::size_t>(next_, 1)); const auto i : std::views::iota(next_, next_ + std::min<std::size_t>(quantum_, entries_ - next_))) {
    const auto entry = (*order_)[i];
    const auto value = text(i);
    rank_ += value != last;
    ranks_[starts_[entry.batch] + entry.row] = rank_;
    last = value;
    ++next_;
  }
  if (next_ < entries_) return Status::Working;
  for (auto& key : keys_) key.most_rank = rank_;
  order_.reset();
  done_ = true;
  SortsWithRanks().fetch_add(1, std::memory_order_relaxed);
  return Status::Sorted;
}

std::atomic<uint64_t>& SortsWithRanks() {
  static std::atomic<uint64_t> sorts{0};
  return sorts;
}
}  // namespace quixote::detail
