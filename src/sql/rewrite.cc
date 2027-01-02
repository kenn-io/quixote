// SPDX-License-Identifier: MIT
#include "sql/rewrite.h"

#include <algorithm>
#include <bit>
#include <cstring>
#include <functional>
#include <numeric>
#include <ranges>
#include <span>
#include <unordered_map>
#include <utility>
#include <variant>

#include "batch.h"
#include "nested.h"
#include "query.h"
#include "sort.h"
#include "utf8.h"

namespace quixote::sql {
namespace {
using detail::Buffer;
using detail::Column;

bool Bit(const Buffer& bits, uint64_t at) {
  return (reinterpret_cast<const uint8_t*>(bits.data())[at / 8] >> (at % 8)) & 1;
}

uint64_t CountBits(const Buffer& bits, uint64_t begin, uint64_t count) {
  uint64_t sum = 0;
  auto at = begin;
  const auto end = begin + count;
  for (; at < end && at % 8; ++at) sum += Bit(bits, at);
  for (; at + 64 <= end; at += 64) {
    uint64_t word;
    std::memcpy(&word, bits.data() + at / 8, 8);
    sum += static_cast<uint64_t>(std::popcount(word));
  }
  for (; at < end; ++at) sum += Bit(bits, at);
  return sum;
}

std::vector<Column> SliceColumns(const Batch& batch, uint64_t begin) {
  const auto all = detail::Columns(batch);
  std::vector<Column> out(all.begin(), all.end());
  for (auto& column : out) column.offset += begin;
  return out;
}

// A change, and the way to those behind it.
class ChangeCursor {
 public:
  explicit ChangeCursor(const Table& changes) : batches_(changes.batches()) { Skip(); }
  bool AtEnd() const { return batch_ == batches_.size(); }
  bool IsNewRow() const {
    const auto& c = Place();
    return c.validity.size() && !Bit(c.validity, c.offset + row_);
  }
  uint64_t place() const {
    const auto& c = Place();
    return static_cast<uint64_t>(reinterpret_cast<const int64_t*>(c.values.data())[c.offset + row_]);
  }
  bool Removes() const {
    const auto& c = detail::Columns(batches_[batch_])[1];
    return Bit(c.values, c.offset + row_);
  }
  void Next() { ++row_, Skip(); }
  // Goes to the first change at `place` or behind it. Returns how many of those before it take a row away.
  uint64_t SkipTo(uint64_t place) {
    uint64_t removed = 0;
    for (; !AtEnd(); ++batch_, row_ = 0) {
      const auto& c = Place();
      const auto* places = reinterpret_cast<const int64_t*>(c.values.data()) + c.offset;
      const auto before = [&](uint64_t row) {
        return (!c.validity.size() || Bit(c.validity, c.offset + row)) && static_cast<uint64_t>(places[row]) < place;
      };
      const auto rows = batches_[batch_].num_rows();
      const bool here = rows && !before(rows - 1);
      const auto end = here ? *std::ranges::partition_point(std::views::iota(row_, rows), before) : rows;
      const auto& removes = detail::Columns(batches_[batch_])[1];
      removed += CountBits(removes.values, removes.offset + row_, end - row_);
      if (here) {
        row_ = end;
        break;
      }
    }
    return removed;
  }
  bool operator==(const ChangeCursor& other) const { return batch_ == other.batch_ && row_ == other.row_; }
  size_t batch() const { return batch_; }
  uint64_t row() const { return row_; }

 private:
  const Column& Place() const { return detail::Columns(batches_[batch_])[0]; }
  void Skip() {
    for (; batch_ < batches_.size() && row_ == batches_[batch_].num_rows(); ++batch_) row_ = 0;
  }
  std::span<const Batch> batches_;
  size_t batch_ = 0;
  uint64_t row_ = 0;
};

// Some neighboring rows of a batch.
struct Piece {
  size_t batch;  // of the old version, or of the changes for new rows
  uint64_t begin, rows;
  // The changes of these rows of the old version, if there are any: the first one, and the one behind the last.
  // `first` is the place of the first row.
  std::optional<std::pair<ChangeCursor, ChangeCursor>> changes = {};
  uint64_t first = 0, removed = 0;
  bool added = false;  // new rows
  bool copy = false;   // whether it does not share the old batch, although it could
};

// Calls `f` for the buffers of some rows of a column, with how many bytes of each they use. The bits for NULL are left
// out, as they are small.
template <class F>
void ForEachBuffer(const Type& type, const Column& col, uint64_t start, uint64_t count, const F& f) {
  start += col.offset;
  uint64_t end = start + count;
  if (type.has_byte_offsets() || type.has_list_offsets()) {
    f(col.offsets, count * type.offset_width());
    start = count ? detail::StringOffset(col, start) : 0;
    end = count ? detail::StringOffset(col, end) : 0;
  }
  if (type.is_nested()) {
    for (size_t c = 0; c < type.fields().size(); ++c)
      ForEachBuffer(type.fields()[c].type, col.children->columns[c], start, end - start, f);
  } else {
    f(col.values, type.has_byte_offsets() ? end - start : (count * detail::ValueBitWidth(type) + 7) / 8);
  }
}

// The dictionary of the entries of a column, or null.
const detail::NestedColumns* DictionaryOf(const Batch& batch, size_t column) {
  const auto* entries = detail::TextEntriesOf(detail::Columns(batch)[column]);
  return entries ? entries->dictionary.get() : nullptr;
}

uint64_t DictionaryBytes(const detail::NestedColumns& dictionary) {
  const auto& texts = dictionary.columns.front();
  return texts.values.capacity() + texts.offsets.capacity() + texts.validity.capacity();
}

// Rows that follow on one another in one batch.
struct Run {
  size_t batch;
  uint64_t row, rows;
};
std::pmr::vector<Run> RunsOf(const std::pmr::vector<detail::SortRow>& rows) {
  std::pmr::vector<Run> runs(rows.get_allocator());
  for (size_t begin = 0, end = 0; begin < rows.size(); begin = end) {
    const auto first = rows[begin];
    while (++end < rows.size() && rows[end].batch == first.batch && rows[end].row - first.row == end - begin) {}
    runs.push_back({first.batch, first.row, end - begin});
  }
  return runs;
}

// The entries of rows that become one batch, if all batches with these rows share a dictionary, as neighbors from one file do.
std::shared_ptr<const detail::TextEntries> JoinedEntries(const std::shared_ptr<detail::QueryBudget>& budget, std::span<const Batch> sources,
                                                         size_t column, std::span<const Run> runs, uint64_t rows) {
  const auto* const dictionary = DictionaryOf(sources.front(), column);
  if (!rows || !dictionary || std::ranges::any_of(sources, [&](const auto& batch) { return DictionaryOf(batch, column) != dictionary; })) return {};
  const auto entries_of = [&](size_t batch) { return detail::TextEntriesOf(detail::Columns(sources[batch])[column]); };
  const uint64_t width = entries_of(0)->width;
  auto numbers = detail::MutableBuffer::Allocate(budget, rows * width);
  auto* to = numbers.data();
  for (const auto& run : runs) {
    std::memcpy(to, entries_of(run.batch)->numbers.data() + (detail::Columns(sources[run.batch])[column].offset + run.row) * width, run.rows * width);
    to += run.rows * width;
  }
  return std::make_shared<const detail::TextEntries>(budget->state()->ledger, std::move(numbers).Freeze(), entries_of(0)->width,
                                                     entries_of(0)->dictionary_rows, entries_of(0)->dictionary);
}

class NewVersion {
 public:
  NewVersion(const Table& table, const TableChanges& changes) : table_(table), changes_(changes) {
    for (size_t c = 0, at = 2; c < changes.updated.size(); ++c) {
      const bool has_values = std::ranges::find(changes.columns, c) != changes.columns.end();
      if (changes.updated[c]) {
        updated_.fields.push_back(table.schema().fields[c]);
        updated_.fields.back().nullable = true;  // checked when the batch gets its schema
        updated_at_.emplace_back(c, at);
      } else {
        others_.fields.push_back(table.schema().fields[c]);
        others_at_.emplace_back(c, c);
      }
      if (has_values)
        new_storage_ = new_storage_ && std::ranges::all_of(changes.rows.batches(), [&](const Batch& b) { return detail::HasOwnStorage(b, at); });
      at += has_values;
    }
  }

  // Whether no new value is in the storage of the old version, as those of SET a = b are.
  bool new_storage() const { return new_storage_; }

  // The rows of one or more pieces with their changes, as one batch.
  Batch Changed(const std::shared_ptr<detail::QueryBudget>& budget, std::span<const Piece> pieces, detail::StoredNumbers& numbers) const {
    const auto& piece = pieces.front();
    const bool same = pieces.size() == 1 && !piece.removed;  // the rows are the same ones as before
    uint64_t rows = 0, changed = 0;
    for (const auto& p : pieces) {
      changed += Check(p);
      rows += p.rows - p.removed;
    }
    std::vector<Column> columns = SliceColumns(table_.batches()[piece.batch], piece.begin);
    if (!rows) return detail::MakeBatch(budget, table_.schema(), 0, columns);
    detail::BudgetResource scratch(budget);
    // Batches of old rows, one for each piece, and behind them those of the changes, with only some of the columns.
    std::vector<Batch> sources;
    const auto gather = [&](const Schema& schema, const Places& at, const std::pmr::vector<detail::SortRow>& from) {
      const auto made = detail::MaterializeRows(budget, &scratch, schema, sources, from);
      std::pmr::vector<Run> runs(&scratch);
      for (size_t c = 0; c < at.size(); ++c) {
        columns[at[c].first] = detail::Columns(made)[c];
        if (!DictionaryOf(sources.front(), c)) continue;
        columns[at[c].first].children = numbers.Keep(budget, [&] {
          if (runs.empty()) runs = RunsOf(from);
          return JoinedEntries(budget, sources, c, runs, from.size());
        });
      }
      sources.clear();
    };
    if (!updated_at_.empty()) {
      const auto first_change = std::ranges::find_if(pieces, [](const Piece& p) { return p.changes.has_value(); });
      const auto* begin = first_change == pieces.end() ? nullptr : &first_change->changes->first;
      if (same && begin && changed == rows && (!piece.copy || new_storage_) && begin->row() + changed <= changes_.rows.batches()[begin->batch()].num_rows()) {
        // Every row changes, and the new values lie side by side.
        const auto values = SliceColumns(changes_.rows.batches()[begin->batch()], begin->row());
        for (const auto& [column, at] : updated_at_) columns[column] = values[at];
      } else {
        const auto first_batch = begin ? begin->batch() : 0;
        auto behind = first_batch;
        std::pmr::vector<detail::SortRow> from(&scratch);
        from.reserve(rows);
        ForEachRow(pieces, [&](size_t p, uint64_t row, const ChangeCursor* change) {
          if (change) behind = change->batch() + 1;
          from.push_back(change ? detail::SortRow{pieces.size() + change->batch() - first_batch, change->row()} : detail::SortRow{p, row});
        });
        for (const auto& p : pieces) sources.push_back(OldRows(budget, updated_, p, updated_at_));
        for (auto b = first_batch; b < behind; ++b) {
          const auto& batch = changes_.rows.batches()[b];
          std::vector<Column> values;
          for (const auto& [column, at] : updated_at_) values.push_back(detail::Columns(batch)[at]);
          sources.push_back(detail::MakeBatch(budget, updated_, batch.num_rows(), values));
        }
        gather(updated_, updated_at_, from);
      }
    }
    if ((!same || piece.copy) && !others_at_.empty()) {
      std::pmr::vector<detail::SortRow> from(&scratch);
      from.reserve(rows);
      ForEachRow(pieces, [&](size_t p, uint64_t row, const ChangeCursor*) { from.push_back({p, row}); });
      for (const auto& p : pieces) sources.push_back(OldRows(budget, others_, p, others_at_));
      gather(others_, others_at_, from);
    }
    detail::DropIdleBits(columns, rows);
    return detail::MakeBatch(budget, table_.schema(), rows, columns);
  }

  Batch Unchanged(const std::shared_ptr<detail::QueryBudget>& budget, const Piece& piece) const {
    auto columns = SliceColumns(table_.batches()[piece.batch], piece.begin);
    detail::DropIdleBits(columns, piece.rows);  // The only NULL can have been in a part that is gone.
    return detail::MakeBatch(budget, table_.schema(), piece.rows, columns);
  }

  Batch NewRows(const std::shared_ptr<detail::QueryBudget>& budget, const Piece& piece) const {
    auto columns = SliceColumns(changes_.rows.batches()[piece.batch], piece.begin);
    detail::DropIdleBits(columns, piece.rows);
    return detail::MakeBatch(budget, table_.schema(), piece.rows, std::span(columns).subspan(2));
  }

 private:
  using Places = std::vector<std::pair<size_t, size_t>>;  // of some columns: in the table, and in the changes

  // Fails if a row changes twice. Returns how many change.
  static uint64_t Check(const Piece& piece) {
    if (!piece.changes) return 0;
    uint64_t changed = 0, next = piece.first;
    for (auto change = piece.changes->first; !(change == piece.changes->second); change.Next()) {
      const auto place = change.place();
      if (place + 1 == next)
        throw EngineError(ErrorCode::Invalid, "more than one row of the source would change the same row of the table; "
                                              "make the rows of the source unique, or add a condition to ON or WHEN");
      if (place < next || place >= piece.first + piece.rows) throw EngineError(ErrorCode::Internal, "changes are not in order");
      next = place + 1;
      ++changed;
    }
    return changed;
  }

  // Calls `f` for each row that stays, with the number of its piece, its row in that, and its change or null.
  template <class F>
  static void ForEachRow(std::span<const Piece> pieces, const F& f) {
    for (size_t p = 0; p < pieces.size(); ++p) {
      const auto& piece = pieces[p];
      if (!piece.changes) {
        for (uint64_t i = 0; i < piece.rows; ++i) f(p, i, nullptr);
        continue;
      }
      auto change = piece.changes->first;
      for (uint64_t i = 0; i < piece.rows; ++i) {
        const bool changes = !(change == piece.changes->second) && change.place() == piece.first + i;
        if (!changes || !change.Removes()) f(p, i, changes ? &change : nullptr);
        if (changes) change.Next();
      }
    }
  }

  // Some columns of a piece as it was. Not of the whole batch, which can be large and is checked when one is made.
  Batch OldRows(const std::shared_ptr<detail::QueryBudget>& budget, const Schema& schema, const Piece& piece, const Places& at) const {
    const auto all = SliceColumns(table_.batches()[piece.batch], piece.begin);
    std::vector<Column> columns;
    for (const auto& [column, in_changes] : at) columns.push_back(all[column]);
    return detail::MakeBatch(budget, schema, piece.rows, columns);
  }

  const Table& table_;
  const TableChanges& changes_;
  Schema updated_, others_;  // the columns that get other values, and those that do not
  Places updated_at_, others_at_;
  bool new_storage_ = true;
};
}  // namespace

Schema SchemaWithPlaces(const Schema& schema) {
  auto out = schema;
  std::string name = "__qx_place";
  while (std::ranges::find(schema.fields, name, &Field::name) != schema.fields.end()) name += "_";
  out.fields.push_back({std::move(name), Type::Int64, false, {}});
  return out;
}

Table WithPlaces(const Table& table, StatementRunner& run) {
  const auto schema = SchemaWithPlaces(table.schema());
  const auto batches = table.batches();
  std::vector<int64_t> first(batches.size());
  std::transform_exclusive_scan(batches.begin(), batches.end(), first.begin(), int64_t{0}, std::plus<>(),
                                [](const Batch& b) { return static_cast<int64_t>(b.num_rows()); });
  return Table::FromBatches(schema, run.build(batches.size(), [&](const auto& budget, size_t b) {
    const auto rows = batches[b].num_rows();
    auto places = detail::MutableBuffer::Allocate(budget, detail::CheckedSize(rows, sizeof(int64_t)));
    auto* out = reinterpret_cast<int64_t*>(places.data());
    std::iota(out, out + rows, first[b]);
    auto columns = SliceColumns(batches[b], 0);
    columns.push_back({std::move(places).Freeze()});
    return detail::MakeBatch(budget, schema, rows, columns);
  }));
}

namespace {
// How many rows share each dictionary that the table keeps, for each column.
using KeptDictionaries = std::vector<std::unordered_map<const detail::NestedColumns*, uint64_t>>;
KeptDictionaries UsefulDictionaries(const Table& table) {
  const auto batches = table.batches();
  const auto& fields = table.schema().fields;
  KeptDictionaries kept(fields.size());
  for (const auto& batch : batches)
    for (size_t c = 0; c < fields.size(); ++c)
      if (const auto* dictionary = DictionaryOf(batch, c)) kept[c][dictionary] += batch.num_rows();
  if (std::ranges::all_of(kept, [](const auto& rows) { return rows.empty(); })) return kept;
  // The bytes of each column, and those of the numbers and dictionaries beside it.
  std::vector<uint64_t> bytes(fields.size()), numbers(fields.size()), more(fields.size());
  for (size_t c = 0; c < fields.size(); ++c) {
    for (const auto& batch : batches) bytes[c] += detail::ColumnRangeBytes(fields[c].type, detail::Columns(batch)[c], 0, batch.num_rows());
    std::erase_if(kept[c], [](const auto& entry) {
      return !detail::TextEntries::WorthKeeping(entry.first->length, DictionaryBytes(*entry.first), entry.second);
    });
    for (const auto& [dictionary, rows] : kept[c]) {
      numbers[c] += rows * detail::TextEntries::WidthFor(dictionary->length);
      more[c] += DictionaryBytes(*dictionary);
    }
    more[c] += numbers[c];
  }
  // Long texts gain most from the numbers, and pay the least for them. So the column comes first whose numbers take the smallest part of it.
  auto room = std::max(std::reduce(bytes.begin(), bytes.end()) / detail::TextEntries::kMostOfTable, detail::TextEntries::kSmall);
  const auto part = [&](size_t c) { return static_cast<double>(more[c]) / static_cast<double>(std::max<uint64_t>(bytes[c], 1)); };
  for (std::vector<bool> done(fields.size());;) {
    std::optional<size_t> best;
    for (size_t c = 0; c < fields.size(); ++c) if (more[c] && !done[c] && (!best || part(c) < part(*best))) best = c;
    if (!best) break;
    done[*best] = true;
    if (more[*best] <= room) room -= more[*best];
    // `bytes` has one more for each row, which says if it is NULL.
    else if (!detail::TextEntries::FewBesideTexts(numbers[*best], bytes[*best] - table.num_rows())) kept[*best].clear();
  }
  return kept;
}

uint64_t RowsOf(const KeptDictionaries& kept, const Batch& batch, size_t column) {
  const auto found = kept[column].find(DictionaryOf(batch, column));
  return found == kept[column].end() ? 0 : found->second;
}

// The batches of a new version, some of which the old one has, too.
std::vector<Batch> WithoutUselessEntries(const Table& table, StatementRunner& run) {
  const auto kept = UsefulDictionaries(table);
  const auto batches = table.batches();
  const auto columns = table.schema().fields.size();
  const auto useless = [&](const Batch& batch, size_t c) { return DictionaryOf(batch, c) && !RowsOf(kept, batch, c); };
  std::vector<size_t> to_make;
  for (size_t b = 0; b < batches.size(); ++b)
    if (std::ranges::any_of(std::views::iota(size_t{0}, columns), [&](size_t c) { return useless(batches[b], c); })) to_make.push_back(b);
  auto made = run.build(to_make.size(), [&](const auto& budget, size_t i) {
    const auto& batch = batches[to_make[i]];
    auto without = SliceColumns(batch, 0);
    for (size_t c = 0; c < columns; ++c) if (useless(batch, c)) without[c].children.reset();
    return detail::MakeBatch(budget, batch.schema(), batch.num_rows(), without);
  });
  std::vector<Batch> out(batches.begin(), batches.end());
  for (size_t i = 0; i < to_make.size(); ++i) out[to_make[i]] = std::move(made[i]);
  return out;
}
}  // namespace

void SettleEntries(const Table& rows) {
  const auto kept = UsefulDictionaries(rows);
  for (const auto& batch : rows.batches())
    for (size_t c = 0; c < kept.size(); ++c)
      if (const auto* entries = detail::TextEntriesOf(detail::Columns(batch)[c]); entries && entries->open) {
        entries->Settle(RowsOf(kept, batch, c));
        entries->open = false;
      }
}

namespace {
// Calls `f` with the old rows in order: pieces with changes, and between them those without, which can be longer.
template <class F>
ChangeCursor ForEachPiece(const Table& table, const TableChanges& changes, const F& f) {
  const auto old = table.batches();
  const auto most = rewrite_piece_rows;
  ChangeCursor change(changes.rows);
  uint64_t first = 0;
  for (size_t b = 0; b < old.size(); ++b) {
    const auto rows = old[b].num_rows();
    uint64_t same = 0;  // the rows from here on have no change yet
    const bool touched = !change.AtEnd() && !change.IsNewRow() && change.place() < first + rows;
    for (uint64_t begin = 0; touched && begin < rows; begin += most) {
      Piece piece{.batch = b, .begin = begin, .rows = std::min(most, rows - begin), .first = first + begin};
      const auto before = change;
      piece.removed = change.SkipTo(piece.first + piece.rows);
      if (change == before) continue;
      piece.changes.emplace(before, change);
      if (same < begin) f(Piece{.batch = b, .begin = same, .rows = begin - same});
      same = begin + piece.rows;
      f(std::move(piece));
    }
    if (same < rows) f(Piece{.batch = b, .begin = same, .rows = rows - same});
    first += rows;
  }
  return change;
}

// Makes the new version. With `copy`, no batch of it shares anything with the old one.
Table WriteVersion(const Table& table, const TableChanges& changes, const NewVersion& version, StatementRunner& run, bool copy) {
  const auto old = table.batches(), added = changes.rows.batches();
  const auto fields = std::span(table.schema().fields);
  const auto most = rewrite_piece_rows;
  // The batches of the new version in order: as they are, or the pieces to make one from.
  std::vector<std::variant<Batch, std::vector<Piece>>> parts;
  parts.reserve(old.size() + added.size());
  constexpr uint64_t kSmallBytes = 2 << 20;  // of a batch that is cheap to copy
  constexpr uint64_t kMostBytes = 16 << 20;  // that one step reads, so that all threads get some
  struct Room {
    uint64_t rows, bytes;
  };
  std::optional<Room> room;  // in the last part, if more pieces can join it
  bool shrunk = false;  // whether the rows that are left need some dictionary no more
  uint64_t changed_rows = 0;
  const auto put = [&](Piece& piece) {
    const Batch& batch = old[piece.batch];
    if (piece.changes) {
      uint64_t changed = 0;
      for (auto change = piece.changes->first; !(change == piece.changes->second); change.Next()) ++changed;
      changed_rows += changed;
      // Most statements leave enough rows in the same place, and need not look at the rest of the table.
      for (size_t c = 0; c < fields.size(); ++c) {
        const auto lost = std::min(piece.rows, changes.updated[c] ? changed : piece.removed);
        const auto* dictionary = lost ? DictionaryOf(batch, c) : nullptr;
        shrunk |= dictionary && !detail::TextEntries::WorthKeeping(dictionary->length, DictionaryBytes(*dictionary), piece.rows - lost);
      }
    }
    const bool whole = piece.rows == batch.num_rows();
    // Each batch costs all later queries, so small neighbors become one, but only once for a table: any two of them fit
    // into one batch.
    const bool small = (copy || (changes.tidy && whole)) && piece.rows < most / 2;
    if (whole && !piece.changes && !copy && !small) {
      room.reset();
      parts.push_back(batch);
      return;
    }
    uint64_t size = 0;
    for (size_t c = 0; c < fields.size() && (piece.removed || small); ++c)
      size += detail::ColumnRangeBytes(fields[c].type, detail::Columns(batch)[c], piece.begin, piece.rows);
    piece.copy = copy;
    if (!piece.removed && !(small && size < kSmallBytes)) {
      room.reset();
      parts.push_back(std::vector{piece});
      return;
    }
    // Where rows go away, all columns are made anew. So neighbors can become one batch at no further cost.
    const auto stay = piece.rows - std::min(piece.rows, piece.removed);
    // But not where a file goes on with another dictionary, because the entries of the texts would be lost.
    const auto same_dictionaries = [&](const Batch& before) {
      return std::ranges::all_of(std::views::iota(size_t{0}, fields.size()),
                                 [&](size_t c) { return DictionaryOf(before, c) == DictionaryOf(batch, c); });
    };
    if (!room || stay > room->rows || size > room->bytes || !same_dictionaries(old[std::get<1>(parts.back()).back().batch])) {
      room = Room{most, std::max(size, kMostBytes)};
      parts.push_back(std::vector<Piece>());
    }
    std::get<1>(parts.back()).push_back(piece);
    *room = {room->rows - stay, room->bytes - size};
  };
  const auto change = ForEachPiece(table, changes, [&](Piece&& piece) {
    for (; copy && piece.rows > most; piece.begin += most, piece.rows -= most) {
      Piece part{.batch = piece.batch, .begin = piece.begin, .rows = most};
      put(part);
    }
    put(piece);
  });
  if (!change.AtEnd()) {
    if (!change.IsNewRow()) throw EngineError(ErrorCode::Internal, "a change has no row in the table");
    uint64_t begin = change.row();
    for (size_t b = change.batch(); b < added.size(); ++b, begin = 0)
      if (begin < added[b].num_rows())
        parts.push_back(std::vector{Piece{.batch = b, .begin = begin, .rows = added[b].num_rows() - begin, .added = true}});
  }

  std::vector<size_t> to_make;
  for (size_t i = 0; i < parts.size(); ++i) {
    const auto* pieces = std::get_if<1>(&parts[i]);
    if (!pieces) continue;
    const auto& piece = pieces->front();
    if (pieces->size() == 1 && !piece.added && !piece.changes && !piece.copy && piece.rows == old[piece.batch].num_rows()) {
      parts[i] = Batch(old[piece.batch]);  // a batch with few rows, but nothing was joined with it
      continue;
    }
    to_make.push_back(i);
  }
  detail::StoredNumbers numbers;
  auto made = run.build(to_make.size(), [&](const auto& budget, size_t i) {
    const auto& pieces = std::get<1>(parts[to_make[i]]);
    const auto& piece = pieces.front();
    if (piece.added) return version.NewRows(budget, piece);
    if (pieces.size() == 1 && !piece.changes && !piece.copy) return version.Unchanged(budget, piece);
    return version.Changed(budget, pieces, numbers);
  });
  numbers.Close();
  for (size_t i = 0; i < to_make.size(); ++i) parts[to_make[i]] = std::move(made[i]);
  std::vector<Batch> out;
  out.reserve(parts.size());
  for (auto& part : parts)
    if (std::get<0>(part).num_rows()) out.push_back(std::move(std::get<0>(part)));
  auto changed = Table::FromBatches(table.schema(), std::move(out));
  // Where many rows are new or gone, those that are left can have much shorter texts. Then the numbers may be too large a part of the table.
  shrunk |= changed_rows && changed_rows >= table.num_rows() / 4;
  return shrunk ? Table::FromBatches(table.schema(), WithoutUselessEntries(changed, run)) : changed;
}
}  // namespace

Table ApplyChanges(const Table& table, const TableChanges& changes, StatementRunner& run) {
  if (!changes.rows.num_rows()) return table;
  const auto old = table.batches();
  const auto fields = std::span(table.schema().fields);

  // A statement that changes a few rows must not pay for the size of the table, so it shares the others. But they keep
  // all of their old storage alive, also what is gone. If they need less than a quarter of it, all rows are copied.
  const auto shares = [&](const Piece& piece, size_t c) { return !piece.removed && !(piece.changes && changes.updated[c]); };
  const auto for_each_buffer = [&](const Piece& piece, size_t c, const auto& f) {
    ForEachBuffer(fields[c].type, detail::Columns(old[piece.batch])[c], piece.begin, piece.rows, f);
  };
  uint64_t gone = 0, made_anew = 0;  // bytes, and values, of which those of a long text count more than others
  if (!ChangeCursor(changes.rows).IsNewRow())
    ForEachPiece(table, changes, [&](const Piece& piece) {
      if (!piece.changes) return;
      uint64_t all = 0, anew = 0;
      for (size_t c = 0; c < fields.size(); ++c)
        for_each_buffer(piece, c, [&](const auto&, uint64_t size) { all += size, anew += shares(piece, c) ? 0 : size; });
      gone += anew;
      made_anew += static_cast<uint64_t>(static_cast<double>(piece.rows * fields.size()) * static_cast<double>(anew) / static_cast<double>(std::max<uint64_t>(all, 1)));
    });
  // Adding up all columns of all batches can take longer than the rest of the statement. What is written anew needs
  // all that it keeps, so until enough old rows are gone, the last result says that there is nothing to copy. A MERGE,
  // which can be small, waits longer: until as many values as half of the table have been made anew.
  bool copy = false;
  auto spare = detail::SpareBytes(table);
  if (spare < 0) made_anew += static_cast<uint64_t>(-spare);
  if (!gone || (spare > 0 && gone < static_cast<uint64_t>(spare))) {
    spare -= static_cast<int64_t>(gone);
  } else if (!changes.tidy && made_anew < table.num_rows() * fields.size() / 2) {
    spare = -static_cast<int64_t>(made_anew);
  } else {
    std::vector<Piece> pieces;
    ForEachPiece(table, changes, [&](const Piece& piece) { pieces.push_back(piece); });
    // The storage that the pieces share, or let go of, and how many bytes of it they use. Neighboring batches can be
    // parts of the same storage, with other lengths if it is an import. Other double entries can stay, and with
    // `origins` also those that came with another import.
    using Storage = detail::Buffer::Storage;
    const auto add_up = [&](bool shared, bool origins, std::vector<Storage>& parts) {
      uint64_t used = 0;
      for (size_t c = 0; c < fields.size(); ++c)
        for (const auto& piece : pieces)
          if (shares(piece, c) == shared)
            for_each_buffer(piece, c, [&](const auto& buffer, uint64_t size) {
              used += size;
              const auto part = buffer.storage();
              for (size_t i = parts.size(); i > 0 && i + 2 > parts.size(); --i)
                if (parts[i - 1].data == part.data && (!origins || parts[i - 1].origin == part.origin)) {
                  parts[i - 1].bytes = std::max(parts[i - 1].bytes, part.bytes);
                  return;
                }
              parts.push_back(part);
            });
      return used;
    };
    const auto sum = [](const std::vector<Storage>& parts) {
      return std::accumulate(parts.begin(), parts.end(), uint64_t{0}, [](uint64_t bytes, const Storage& part) { return bytes + part.bytes; });
    };
    std::vector<Storage> parts, others;
    const auto needed = add_up(true, false, parts);
    add_up(false, false, others);
    auto kept = sum(parts) + sum(others);
    if (needed < kept / 4) {
      // That can be too much. Exactly: each storage once, and of those that go away only what comes from the same import
      // as one that stays.
      parts.clear();
      others.clear();
      add_up(true, true, parts);
      add_up(false, true, others);
      std::ranges::sort(parts, {}, &Storage::origin);
      std::erase_if(others, [&](const Storage& part) { return !std::ranges::binary_search(parts, part.origin, {}, &Storage::origin); });
      parts.insert(parts.end(), others.begin(), others.end());
      std::ranges::sort(parts, [](const Storage& a, const Storage& b) { return std::pair(a.data, b.bytes) < std::pair(b.data, a.bytes); });
      const auto twice = std::ranges::unique(parts, {}, &Storage::data);  // keeps the longest
      parts.erase(twice.begin(), twice.end());
      kept = sum(parts);
    }
    copy = needed < kept / 4;
    spare = std::max<int64_t>(0, static_cast<int64_t>(needed) - static_cast<int64_t>(kept / 4));
  }

  const NewVersion version(table, changes);
  const auto finish = [&](Table next) {
    // The next statement has to add up again if new values are in storage that this one took for gone.
    detail::SetSpareBytes(next, version.new_storage() ? spare : std::min<int64_t>(spare, 0));
    return next;
  };
  if (copy) {
    // The statement can do without the copy, so it does not fail if there is not enough memory for it.
    try {
      return finish(WriteVersion(table, changes, version, run, true));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }
  return finish(WriteVersion(table, changes, version, run, false));
}

// --- UPDATE, DELETE and MERGE as queries -----------------------------------------

namespace {
constexpr const char* kPlace = "__qx_place";

ExprAst BooleanLiteral(bool value, Position pos) {
  auto out = Node(ExprKind::Boolean, pos);
  out.flag = value;
  return out;
}
}  // namespace

std::shared_ptr<TableRefAst> PlannedTable(Relation rel, Position pos) {
  auto out = std::make_shared<TableRefAst>();
  out->pos = pos;
  out->planned = std::make_shared<const Relation>(std::move(rel));
  return out;
}

std::optional<ChangingStatement> AsChanging(const StatementAst& stmt) {
  const auto as = [](std::string_view verb, const auto& s) { return ChangingStatement{verb, s.catalog, s.schema, s.name, s.pos}; };
  if (const auto* s = std::get_if<UpdateAst>(&stmt.body)) return as("UPDATE", *s);
  if (const auto* s = std::get_if<DeleteAst>(&stmt.body)) return as("DELETE from", *s);
  if (const auto* s = std::get_if<MergeAst>(&stmt.body)) return as("MERGE INTO", *s);
  return {};
}

std::vector<const ExprAst*> ValuesOf(const std::vector<std::pair<std::string, ExprAst>>& assignments, const Schema& schema,
                                     Position pos) {
  std::vector<const ExprAst*> out(schema.fields.size(), nullptr);
  std::vector<bool> taken(schema.fields.size());
  for (const auto& [column, value] : assignments) out[StoredColumn(schema, column, taken, "UPDATE", pos)] = &value;
  return out;
}

PreparedChanges PrepareChanges(const detail::SessionCatalog& cat, const detail::CatalogSnapshot& snapshot,
                               const StatementAst& stmt) {
  const auto s = AsChanging(stmt).value();
  PreparedChanges out{ResolveStoredTable(cat, snapshot, s.catalog, s.schema, s.name, s.verb, s.pos), true, {}, {}};
  const Schema& schema = out.stored.table.schema();
  out.updated.resize(schema.fields.size());
  if (const auto* merge = std::get_if<MergeAst>(&stmt.body)) {
    out.places = false;
    PrepareMerge(*merge, out);
  } else if (const auto* up = std::get_if<UpdateAst>(&stmt.body)) {
    out.columns = ColumnsOf(*up, schema);
    for (const auto i : out.columns) out.updated[i] = true;
  }
  return out;
}

std::vector<size_t> ColumnsOf(const UpdateAst& update, const Schema& schema) {
  std::vector<size_t> out;
  const auto values = ValuesOf(update.assignments, schema, update.pos);
  for (size_t i = 0; i < values.size(); ++i) {
    if (!values[i]) continue;
    // An aggregate or window would change how many rows there are.
    if (ContainsAggregate(*values[i]) || ContainsWindow(*values[i]) || ContainsUnnest(*values[i]))
      Fail(values[i]->pos, "UPDATE values cannot use aggregate or window functions or unnest; use a scalar subquery");
    out.push_back(i);
  }
  return out;
}

void ForEachValue(const StatementAst& stmt, const Schema& schema, const RecordTypes& record) {
  const auto each = [&](const std::vector<const ExprAst*>& values) {
    for (size_t i = 0; i < values.size(); ++i)
      if (values[i]) record(*values[i], schema.fields[i].type);
  };
  if (const auto* merge = std::get_if<MergeAst>(&stmt.body)) {
    record(merge->on, Type::Boolean);
    for (const auto& c : merge->clauses) {
      if (c.condition) record(*c.condition, Type::Boolean);
      each(ValuesOf(c, schema));
    }
  } else if (const auto* up = std::get_if<UpdateAst>(&stmt.body)) {
    each(ValuesOf(up->assignments, schema, up->pos));
    if (up->where) record(*up->where, Type::Boolean);
  } else if (const auto* del = std::get_if<DeleteAst>(&stmt.body)) {
    if (del->where) record(*del->where, Type::Boolean);
  }
}

TargetRows ReadTarget(PlannerState& st, const std::string& name, size_t hidden) {
  TargetRows out{{*st.rewrite_source, {}}, {}};
  auto& columns = out.rows.columns;
  out.rows.query = RenameToFresh(st, out.rows.query, name, columns);
  for (auto& c : std::span(columns).last(hidden)) {
    out.hidden.push_back(c.physical);
    c.qualifier = c.folded_qualifier = c.name = c.folded_name = {};
    c.hidden = true;
  }
  return out;
}

Query SelectChanges(PlannerState& st, Relation rows, const std::string& place, bool removes, std::vector<ExprAst> values,
                    const PreparedChanges& prepared, Position pos) {
  ExprAst at;  // NULL
  at.pos = pos;
  if (!place.empty()) at = PhysicalColumn(place, pos);
  std::vector<SelectItemAst> items{{CastTo(std::move(at), Type::Int64, pos), kPlace}, {BooleanLiteral(removes, pos), "__qx_removed"}};
  for (size_t i = 0; i < values.size(); ++i) {
    const auto column = prepared.columns[i];
    const auto& type = prepared.stored.table.schema().fields[column].type;
    items.push_back({CastTo(std::move(values[i]), type, pos), "__qx_value" + std::to_string(column)});
  }
  return PlanQuery(st, SelectFrom(PlannedTable(std::move(rows), pos), std::move(items), std::nullopt, pos)).query;
}

Query SortChanges(const Query& changes) { return changes.Sort({{kPlace}}); }

namespace {
// The rows that an UPDATE or DELETE changes.
struct ChangedRows {
  TargetRows target;
  std::vector<ExprAst> values;  // of the columns that an UPDATE sets, in the order of the table
  bool in_order = true;         // as in the table
};

ChangedRows PlanChangedRows(PlannerState& st, const StatementAst& stmt, const Schema& schema, size_t hidden) {
  const auto* up = std::get_if<UpdateAst>(&stmt.body);
  const auto& where = up ? up->where : std::get<DeleteAst>(stmt.body).where;
  const auto s = AsChanging(stmt).value();
  ChangedRows out{ReadTarget(st, s.name, hidden), {}};
  auto& rows = out.target.rows;
  // Before the SELECT below, so that no name in the condition can mean one of its outputs.
  if (where) {
    RefuseHostCalls(st, *where, "WHERE");
    // One by one, as in a SELECT: the first ones keep rows from the others, which could fail for them.
    std::vector<const ExprAst*> conjuncts;
    SplitConjuncts(*where, conjuncts);
    std::vector<ExprAst> conditions;
    for (const auto* c : conjuncts) conditions.push_back(*c);
    const auto table = PlannedTable(std::move(rows), s.pos);
    rows = PlanWithSubqueries(st, SelectAst(), [&] { return PlanFromWithPredicates(st, *table, conditions); });
  }
  // A filter and a projection keep the order of the rows. The joins for a subquery do not, and nobody
  // promises it for a function of the host.
  out.in_order = !(where && ContainsSubquery(*where));
  const HostCalls host(st, rows);
  if (up) {
    for (const auto* value : ValuesOf(up->assignments, schema, up->pos)) {
      if (!value) continue;
      out.in_order = out.in_order && !ContainsSubquery(*value) && !host.In({{*value, ""}});
      out.values.push_back(*value);
      SettleOnNames(st, out.values.back(), {rows}, {0});
    }
  }
  return out;
}
}  // namespace

std::optional<Query> PlanChanges(PlannerState& st, const StatementAst& stmt, const PreparedChanges& prepared) {
  if (const auto* merge = std::get_if<MergeAst>(&stmt.body))
    return PlanWithSubqueries(st, SelectAst(), [&] { return PlanMerge(st, *merge, prepared); });
  auto [target, values, in_order] = PlanChangedRows(st, stmt, prepared.stored.table.schema(), 1);
  auto changes = SelectChanges(st, std::move(target.rows), target.hidden.front(), std::holds_alternative<DeleteAst>(stmt.body),
                               std::move(values), prepared, AsChanging(stmt)->pos);
  return in_order ? changes : SortChanges(changes);
}

Query PlanChangesOfHost(PlannerState& st, const StatementAst& stmt, const Schema& schema, const std::vector<size_t>& columns) {
  const auto pos = AsChanging(stmt)->pos;
  const auto* up = std::get_if<UpdateAst>(&stmt.body);
  auto [target, values, in_order] = PlanChangedRows(st, stmt, schema, st.rewrite_source->schema().fields.size() - schema.fields.size());
  std::vector<SelectItemAst> items;
  for (const auto& hidden : target.hidden) items.push_back({PhysicalColumn(hidden, pos), "__qx_row" + std::to_string(items.size())});
  auto value = values.begin();
  const auto set = up ? ColumnsOf(*up, schema) : std::vector<size_t>();
  for (const auto column : columns) {
    const bool changes = std::ranges::binary_search(set, column);
    items.push_back({changes ? CastTo(std::move(*value++), schema.fields[column].type, pos)
                             : PhysicalColumn(target.rows.columns[column].physical, pos),
                     "__qx_value" + std::to_string(column)});
  }
  return PlanQuery(st, SelectFrom(PlannedTable(std::move(target.rows), pos), std::move(items), std::nullopt, pos)).query;
}
}  // namespace quixote::sql
