// SPDX-License-Identifier: MIT
#include "merge_parts.h"

#include <algorithm>
#include <bit>

#include "profile.h"
#include "utf8.h"

namespace quixote::detail {
namespace {
bool Valid(const Column& column, uint64_t row) {
  const auto at = column.offset + row;
  return !column.validity.size() || (uint8_t(column.validity.data()[at / 8]) >> (at % 8) & 1);
}
}  // namespace

void KeyBytes::Make(std::span<const Column> columns, uint64_t row, Made& made) const {
  made.size = 0;
  made.cut = false;
  const auto put = [&](std::byte byte) {
    if (made.size == most) made.cut = true;
    else made.bytes[made.size++] = byte;
  };
  for (const auto& key : plan_.order) {
    const auto& type = plan_.schema.fields[key.column].type;
    const auto& column = columns[key.column];
    const auto valid = Valid(column, row);
    put(std::byte(valid == key.nulls_first));
    if (valid) {
      const auto flip = key.descending ? std::byte{0xFF} : std::byte{0};
      const auto word = [&](uint64_t value) { for (int shift = 56; shift >= 0; shift -= 8) put(std::byte(value >> shift) ^ flip); };
      if (type.has_byte_offsets()) {
        // Zero ends a text. A zero in it has another byte after it, which comes later than any end.
        const auto text = *StringAt(column, row);
        for (const char c : text) {
          put(std::byte(c) ^ flip);
          if (!c) put(std::byte{0xFF} ^ flip);
          if (made.cut) break;
        }
        put(flip), put(flip);
      } else if (type.id() == TypeId::Decimal128) {
        const auto source = SourceOf(type, column);
        Int128 value;
        if (source.load == KeyWords::Source::Load::Decimal) std::memcpy(&value, source.values + (source.offset + row) * sizeof(value), sizeof(value));
        else value = int64_t(WordOf(source, row) ^ (uint64_t{1} << 63));
        word(uint64_t(value >> 64) ^ (uint64_t{1} << 63)), word(uint64_t(value));
      } else {
        word(WordOf(SourceOf(type, column), row));
      }
    }
    if (made.cut) return;
  }
}

int RowPlace::Compare(const RowPlace& other) const {
  const auto size = std::min(key.size(), other.key.size());
  if (const int order = size ? std::memcmp(key.data(), other.key.data(), size) : 0) return order;
  if (key.size() != other.key.size()) return key.size() < other.key.size() ? -1 : 1;
  if (cut) return 0;
  if (first != other.first) return first < other.first ? -1 : 1;
  return second < other.second ? -1 : second > other.second;
}

void RunIndex::Add(uint64_t offset, uint64_t rows, const KeyBytes::Made& key, uint64_t place) {
  keys_.insert(keys_.end(), key.bytes.begin(), key.bytes.begin() + std::ptrdiff_t(key.size));
  blocks_.push_back({offset, rows_, place, keys_.size(), key.cut});
  rows_ += rows;
}

void RunIndex::MakeRoom() {
  if (blocks_.size() == blocks_.capacity()) blocks_.reserve(std::max<std::size_t>(16, 2 * blocks_.capacity()));
  if (keys_.capacity() - keys_.size() < KeyBytes::most) keys_.reserve(2 * keys_.capacity() + KeyBytes::most);
}

void RunIndex::Append(const RunIndex& from, std::size_t block) {
  const auto& b = from.blocks_[block];
  const auto begin = block ? from.blocks_[block - 1].key_end : 0;
  keys_.insert(keys_.end(), from.keys_.begin() + std::ptrdiff_t(begin), from.keys_.begin() + std::ptrdiff_t(b.key_end));
  blocks_.push_back({b.offset, rows_, b.place, keys_.size(), b.cut});
  rows_ += from.rows(block);
}

MergeParts::MergeParts(std::pmr::memory_resource* resource, Sort sort)
    : sort_(std::move(sort)), keys_(sort_.plan), resource_(resource), runs_(resource), borders_(resource), workers_(resource), window_(resource) {}

std::size_t MergeParts::FirstBlock(uint32_t run, Border border) const {
  std::size_t from = 0, to = runs_[run].index->size();
  while (from < to) {
    const auto middle = from + (to - from) / 2;
    if (Before(run, middle, border)) from = middle + 1;
    else to = middle;
  }
  return from;
}

uint64_t MergeParts::FirstRow(uint32_t run, std::size_t block, const Batch& rows, Border border) const {
  const auto to_find = First(border);
  const auto columns = Columns(rows);
  const auto before = runs_[run].index->rows_before(block);
  KeyBytes::Made made;
  uint64_t from = 0, to = rows.num_rows();
  while (from < to) {
    const auto middle = from + (to - from) / 2;
    keys_.Make(columns, middle, made);
    RowPlace place{std::span(made.bytes).first(made.size), made.cut, run, before + middle};
    if (sort_.places) {
      const auto& last = columns.back();
      std::memcpy(&place.first, last.values.data() + (last.offset + middle) * sizeof(uint64_t), sizeof(uint64_t));
      place.second = 0;
    }
    if (place.Compare(to_find) < 0) from = middle + 1;
    else to = middle;
  }
  return from;
}

uint64_t MergeParts::RowsBefore(Border border) const {
  uint64_t rows = 0;
  for (uint32_t run = 0; run < runs_.size(); ++run)
    if (const auto block = FirstBlock(run, border)) rows += runs_[run].index->rows_before(block - 1);
  return rows;
}

bool MergeParts::Plan(std::span<const Run> runs, std::size_t contexts, uint64_t bytes, uint64_t largest) {
  uint64_t blocks = 0, all_bytes = 0;
  for (const auto& run : runs) {
    if (!run.index->size()) return false;
    blocks += run.index->size(), all_bytes += run.bytes;
  }
  // A context has a block of each run and makes one piece. While it does that, its part waits in memory, and so does the piece
  // that goes out. The larger a part, the fewer blocks are read twice: at the border, that is one of each run.
  const auto overhead = Overhead(sort_.spill_schema);
  const uint64_t heads = runs.size() * (largest + overhead), piece = sort_.piece + overhead;
  each_ = heads + 2 * piece;
  // Rather let fewer contexts work than read most blocks twice, but at least two.
  const auto shortest = std::max(heads, piece);
  contexts = std::min<uint64_t>(contexts, std::max(bytes / (each_ + 2 * shortest), std::min<uint64_t>(2, bytes / (each_ + shortest))));
  if (contexts < 2) return false;
  const auto part_bytes = std::min(2 * heads, bytes / contexts - each_);
  // With few blocks, rather read some twice than let contexts wait.
  const auto usual = all_bytes / blocks + overhead;
  const uint64_t size = std::max<uint64_t>((runs.size() + 1) / 2, std::min(part_bytes / usual, blocks / (2 * contexts)));
  if (blocks < 2 * size) return false;
  runs_.assign(runs.begin(), runs.end());
  // With many blocks, only some of them can become a border.
  const auto step = std::max<uint64_t>(1, size / (2 * runs.size()));
  borders_.reserve(blocks / step + runs.size());
  for (uint32_t run = 0; run < runs.size(); ++run)
    for (uint32_t block = 0; block < runs[run].index->size(); block += uint32_t(step)) borders_.push_back({run, block});
  std::sort(borders_.begin(), borders_.end(), [&](Border a, Border b) {
    const auto order = First(a).Compare(First(b));
    return order ? order < 0 : std::pair(a.run, a.block) < std::pair(b.run, b.block);
  });
  std::size_t count = 0;
  for (std::size_t at = size / step; at < borders_.size(); at += size / step)
    if (!count || First(borders_[count - 1]).Compare(First(borders_[at])) < 0) borders_[count++] = borders_[at];
  borders_.resize(count);
  if (const auto limit = sort_.plan.row_limit) {
    // What begins after the last row that is wanted need not be merged.
    const auto last = std::partition_point(borders_.begin(), borders_.end(), [&](Border border) { return RowsBefore(border) < *limit; });
    if (last != borders_.end()) borders_.erase(last + 1, borders_.end()), bounded_ = true;
  }
  if (parts() < 2) return false;
  contexts = std::min(contexts, parts());
  most_waiting_ = contexts * std::max(part_bytes, piece);
  workers_.reserve(contexts);
  for (std::size_t i = 0; i < contexts; ++i) {
    auto& worker = workers_.emplace_back(std::make_shared<BudgetResource>(sort_.budget));
    worker.cursors.resize(runs.size());
    worker.blocks.resize(runs.size());
    worker.heads.reserve(runs.size());
    worker.runs.reserve(runs.size());
    worker.batches.reserve(runs.size());
  }
  ahead_ = std::min(parts(), 2 * contexts);
  window_.reserve(ahead_);
  for (std::size_t i = 0; i < ahead_; ++i) window_.emplace_back(resource_);
  Divided().fetch_add(1, std::memory_order_relaxed);
  return true;
}

std::atomic<uint64_t>& MergeParts::Divided() {
  static constinit std::atomic<uint64_t> count{0};
  return count;
}

void MergeParts::Begin(Worker& worker) const {
  for (uint32_t run = 0; run < runs_.size(); ++run) {
    auto& cursor = worker.cursors[run] = {};
    worker.blocks[run].reset();  // It can come straight from a part that it gave back.
    if (!worker.part) {
      cursor.found = true;
      continue;
    }
    // The border can lie in the block before the first one that begins after it.
    const auto border = borders_[worker.part - 1];
    const auto block = FirstBlock(run, border);
    cursor = {block ? block - 1 : 0, 0, !block, false};
  }
}

bool MergeParts::Misses(const Worker& worker) const {
  for (std::size_t run = 0; run < runs_.size(); ++run)
    if (!worker.cursors[run].ended && !worker.blocks[run]) return true;
  return false;
}

void MergeParts::Load(Worker& worker) const {
  for (uint32_t run = 0; run < runs_.size(); ++run) {
    auto& cursor = worker.cursors[run];
    if (cursor.ended || worker.blocks[run]) continue;
    const auto& index = *runs_[run].index;
    if (cursor.block == index.size() || (worker.part < borders_.size() && !Before(run, cursor.block, borders_[worker.part]))) {
      cursor.ended = true;
      continue;
    }
    SpillReader reader(index.offset(cursor.block));
    worker.blocks[run] = reader.Next(*runs_[run].file, sort_.spill_schema, sort_.budget);
    if (!worker.blocks[run]) throw EngineError(ErrorCode::IO, "a run on disk ends too early");
  }
}

void MergeParts::Settle(Worker& worker, uint32_t run) const {
  auto& cursor = worker.cursors[run];
  auto& block = worker.blocks[run];
  if (!cursor.found) cursor.row = FirstRow(run, cursor.block, *block, borders_[worker.part - 1]), cursor.found = true;
  if (cursor.row < block->num_rows()) return;
  block.reset();
  ++cursor.block, cursor.row = 0;
}

std::optional<Batch> MergeParts::Merge(Worker& worker, uint64_t& bytes) const {
  worker.heads.clear(), worker.runs.clear(), worker.batches.clear(), worker.rows.clear();
  for (uint32_t run = 0; run < runs_.size(); ++run) {
    auto& cursor = worker.cursors[run];
    auto& block = worker.blocks[run];
    if (!block) continue;
    // The rows of the part end in this block if the next one begins behind its border.
    auto end = block->num_rows();
    if (worker.part < borders_.size()) {
      const auto border = borders_[worker.part];
      if (cursor.block + 1 == runs_[run].index->size() || !Before(run, cursor.block + 1, border)) end = FirstRow(run, cursor.block, *block, border);
    }
    if (cursor.row >= end) {
      block.reset();
      cursor.ended = true;
      continue;
    }
    worker.heads.emplace_back().Open(sort_.words, sort_.sizes, *block, sort_.places, cursor.row, end);
    worker.runs.push_back(run);
    worker.batches.push_back(*block);
  }
  if (worker.heads.empty()) return {};
  const auto room = [&] {
    if (worker.rows.size() < worker.rows.capacity()) return true;
    worker.rows.reserve(std::max<std::size_t>(256, 2 * worker.rows.capacity()));
    return true;
  };
  MergeRows<most_runs>(worker.heads, sort_.words, 32768, sort_.piece, room, worker.rows);
  auto merged = MaterializeRows(sort_.budget, worker.resource.get(), sort_.plan.schema, worker.batches, worker.rows, sort_.narrow);
  for (std::size_t i = 0; i < worker.heads.size(); ++i) {
    const auto run = worker.runs[i];
    auto& cursor = worker.cursors[run];
    cursor.row = worker.heads[i].row.row;
    if (cursor.row < worker.blocks[run]->num_rows()) continue;
    worker.blocks[run].reset();
    ++cursor.block, cursor.row = 0;
  }
  worker.batches.clear();
  bytes = OwnedBytes(merged, *sort_.budget) + Overhead(sort_.plan.schema);
  return merged;
}

void MergeParts::Drop(Worker& worker) {
  for (auto& block : worker.blocks) block.reset();
  worker.batches.clear();
  std::pmr::vector<SortRow>(worker.resource.get()).swap(worker.rows);
}

void MergeParts::TellNeedsLocked() const {
  sort_.needs(ended_ ? 0 : (workers_.size() - std::min(active_, workers_.size())) * each_ + most_waiting_ - std::min(waiting_, most_waiting_));
}

void MergeParts::HoldLocked(Worker& worker, bool holds) {
  if (worker.holds == holds) return;
  worker.holds = holds;
  holds ? ++active_ : --active_;
  TellNeedsLocked();
}

void MergeParts::FreeLocked(Part& part) {
  waiting_ -= std::exchange(part.bytes, 0);
  part.ready.clear();
  part.given = 0;
  part.phase = Part::Phase::Free;
}

void MergeParts::EndLocked(State state) {
  const auto free = [&]<class T>(std::pmr::vector<T>& list) { std::pmr::vector<T>(list.get_allocator()).swap(list); };
  // The list of contexts stays, since others can be about to look at theirs. Without the lock they touch these lists only while
  // they hold memory, and now none does.
  for (auto& worker : workers_)
    free(worker.cursors), free(worker.blocks), free(worker.heads), free(worker.runs), free(worker.batches), free(worker.rows);
  free(window_), free(borders_), free(runs_);
  state_.store(state, std::memory_order_release);
}

void MergeParts::ShrinkLocked() {
  ahead_ = std::max<std::size_t>(1, ahead_ / 2);
  // Those that a context still works on it gives back itself.
  for (auto part = first_ + ahead_; part < std::min(first_ + window_.size(), parts()); ++part)
    if (At(part).phase == Part::Phase::Done) FreeLocked(At(part));
}

void MergeParts::GiveLocked(bool& wake, bool& full, bool& failed) {
  const auto limit = sort_.plan.row_limit.value_or(UINT64_MAX), offset = sort_.plan.row_offset;
  while (!ended_) {
    auto& part = At(first_);
    for (; part.given < part.ready.size(); ++part.given) {
      auto& batch = part.ready[part.given];
      const auto rows = batch->num_rows();
      const auto begin = std::min(rows, offset - std::min(offset, rows_out_)), end = std::min(rows, limit - rows_out_);
      if (begin < end) {
        const auto given = sort_.give(begin || end < rows ? sort_.slice(*batch, begin, end - begin) : *batch);
        full = given == Given::Full, failed = given == Given::Failed;
        if (given != Given::Yes) return;
        began_ = true;
      }
      batch.reset();
      rows_out_ += end;
      if (rows_out_ == limit) {
        ended_ = wake = true;
        return;
      }
    }
    part.ready.clear();
    part.given = 0;
    if (part.phase != Part::Phase::Done) return;
    part.phase = Part::Phase::Free;
    wake = true;
    if (++first_ == parts()) ended_ = true;
    else waiting_ -= std::exchange(At(first_).bytes, 0);
  }
}

InvokeResult MergeParts::Step(QueryState& query, std::size_t context) {
  if (context >= workers_.size()) return InvokeResult::Waiting;
  auto& worker = workers_[context];
  bool wake = false, full = false, failed = false, works = false, begins = false, ended = false;
  std::exception_ptr error;
  if (worker.refused) Drop(worker);
  {
    std::lock_guard lock(mutex_);
    if (state() != State::Working) return InvokeResult::Waiting;
    GiveLocked(wake, full, failed);
    const auto give_back = [&] {
      FreeLocked(At(worker.part));
      worker.part = kNone;
      wake = true;
    };
    if (worker.refused && ended_) {
      worker.refused = nullptr;  // All rows that anybody wants are out.
    } else if (worker.refused) {
      HoldLocked(worker, false);
      const bool others = active_ || waiting_ || ahead_ > 1 || full;
      if (others) {
        ShrinkLocked();
        if (worker.part != first_) give_back();
        worker.refused = nullptr;
        wake = true;
      } else if (began_) {
        error = worker.refused;
      } else {
        worker.part = kNone;
        worker.refused = nullptr;
        EndLocked(State::NoMemory);
        wake = true;
      }
    }
    ended = ended_;
    if (!ended && !failed && !error && state() == State::Working) {
      if (worker.part != kNone && worker.part >= first_ + ahead_) give_back();
      // The first part goes on in any case, but once there is little memory, only after the others have given back theirs.
      const auto may_work = [&](std::size_t part) {
        return part == first_ ? !full && (worker.holds || ahead_ > 1 || !active_) : waiting_ + sort_.piece <= most_waiting_;
      };
      for (auto part = first_; worker.part == kNone && part < std::min(first_ + ahead_, parts()); ++part) {
        if (At(part).phase != Part::Phase::Free) continue;
        if (!may_work(part)) break;
        At(part).phase = Part::Phase::Taken;
        worker.part = part;
        begins = true;
      }
      works = worker.part != kNone && (begins || may_work(worker.part));
      // From here on nobody frees the runs until this context has let go.
      if (works) HoldLocked(worker, true);
    }
  }
  if (wake) query.Wake();
  if (error) std::rethrow_exception(error);
  if (failed) return InvokeResult::Cancelled;
  if (begins) Begin(worker);
  if (!works) {
    // A context that waits for its turn keeps its blocks. Without a part, or at the end, it lets go of all.
    if (ended || (worker.part == kNone && worker.holds)) {
      if (worker.holds) Drop(worker);
      worker.part = kNone;
      std::lock_guard lock(mutex_);
      const bool held = worker.holds;
      HoldLocked(worker, false);
      if (ended && !active_ && state() == State::Working) {
        EndLocked(State::Done);
        wake = true;
      } else {
        wake = held;
      }
    } else {
      wake = false;
    }
    if (wake) query.Wake();
    return full ? InvokeResult::OutputBlocked : InvokeResult::Waiting;
  }

  ProfileScope phase(sort_.profile, "Sort.Merge");
  std::optional<Batch> merged;
  uint64_t bytes = 0;
  bool done = false;
  try {
    if (Misses(worker)) {
      query.StartIO(context, [this, &worker] {
        try {
          Load(worker);
        } catch (const EngineError& e) {
          if (e.code() != ErrorCode::ResourceLimit) throw;
          worker.refused = std::current_exception();
        }
      });
      return InvokeResult::Ready;
    }
    for (uint32_t run = 0; run < runs_.size(); ++run) if (worker.blocks[run]) Settle(worker, run);
    if (Misses(worker)) return InvokeResult::Ready;
    {
      std::lock_guard lock(mutex_);
      auto& ready = At(worker.part).ready;
      if (ready.size() == ready.capacity()) ready.reserve(std::max<std::size_t>(4, 2 * ready.capacity()));
    }
    merged = Merge(worker, bytes);
    done = !merged;
  } catch (const EngineError& e) {
    if (e.code() != ErrorCode::ResourceLimit) throw;
    worker.refused = std::current_exception();
    return InvokeResult::Ready;
  }
  wake = full = failed = false;
  {
    std::lock_guard lock(mutex_);
    auto& part = At(worker.part);
    if (merged) {
      part.ready.push_back(std::move(merged));
      if (worker.part != first_) part.bytes += bytes, waiting_ += bytes;
    }
    if (done) {
      part.phase = Part::Phase::Done;
      worker.part = kNone;
      HoldLocked(worker, false);  // Its blocks are all gone.
    }
    GiveLocked(wake, full, failed);
    TellNeedsLocked();
  }
  if (wake) query.Wake();
  return failed ? InvokeResult::Cancelled : InvokeResult::Ready;
}
}  // namespace quixote::detail
