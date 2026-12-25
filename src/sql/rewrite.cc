// SPDX-License-Identifier: MIT
#include "sql/rewrite.h"

#include <algorithm>
#include <functional>
#include <numeric>
#include <span>
#include <utility>

#include "batch.h"
#include "nested.h"
#include "sort.h"

namespace quixote::sql {
namespace {
using detail::Buffer;
using detail::Column;

bool Bit(const Buffer& bits, uint64_t at) {
  return (reinterpret_cast<const uint8_t*>(bits.data())[at / 8] >> (at % 8)) & 1;
}

std::vector<Column> SliceColumns(const Batch& batch, uint64_t begin) {
  const auto all = detail::Columns(batch);
  std::vector<Column> out(all.begin(), all.end());
  for (auto& column : out) column.offset += begin;
  return out;
}

// The changes one after the other.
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
  size_t batch() const { return batch_; }
  uint64_t row() const { return row_; }

 private:
  const Column& Place() const { return detail::Columns(batches_[batch_])[0]; }
  void Skip() {
    while (batch_ < batches_.size() && row_ == batches_[batch_].num_rows()) ++batch_, row_ = 0;
  }
  std::span<const Batch> batches_;
  size_t batch_ = 0;
  uint64_t row_ = 0;
};

// Some rows of a batch of the new version.
struct Piece {
  size_t batch;          // of the old version, or of the changes for new rows
  uint64_t begin, rows;  // in that batch
  uint64_t first = 0;    // the place of its first row
  std::optional<ChangeCursor> changes;  // where those of its rows start, if there are any
  uint64_t removed = 0;
  bool added = false;  // new rows
};

class NewVersion {
 public:
  NewVersion(const Table& table, const TableChanges& changes) : table_(table), changes_(changes) {
    for (size_t c = 0; c < changes.columns.size(); ++c) {
      if (!changes.updated[changes.columns[c]]) continue;
      auto field = table.schema().fields[changes.columns[c]];
      field.nullable = true;  // checked when the batch gets its schema
      updated_.fields.push_back(std::move(field));
      updated_at_.push_back(2 + c);
    }
  }

  // The old rows of a piece with their changes.
  Batch Changed(const std::shared_ptr<detail::QueryBudget>& budget, const Piece& piece) const {
    const Batch& old = table_.batches()[piece.batch];
    detail::BudgetResource scratch(budget);
    // Where the rows of the new batch are: 0 stands for the old batch, and the others for those of the changes.
    std::pmr::vector<detail::SortRow> values(&scratch), stay(&scratch);
    values.reserve(piece.rows - piece.removed);
    if (piece.removed) stay.reserve(piece.rows - piece.removed);
    auto change = *piece.changes;
    const auto first_batch = change.batch();
    auto last_batch = first_batch;
    for (uint64_t i = 0; i < piece.rows; ++i) {
      const auto row = piece.begin + i;
      const bool changes = !change.AtEnd() && !change.IsNewRow() && change.place() == piece.first + i;
      if (!changes || !change.Removes()) {
        values.push_back(changes ? detail::SortRow{1 + change.batch() - first_batch, change.row()} : detail::SortRow{0, row});
        if (piece.removed) stay.push_back({0, row});
      }
      if (changes) last_batch = change.batch(), change.Next();
    }

    std::vector<Column> columns = SliceColumns(old, piece.begin);
    if (!updated_.fields.empty()) {
      std::vector<Batch> sources{Updated(budget, old, [&](size_t c) { return changes_.columns[c - 2]; })};
      for (auto b = first_batch; b <= last_batch; ++b)
        sources.push_back(Updated(budget, changes_.rows.batches()[b], [](size_t c) { return c; }));
      const auto made = detail::MaterializeRows(budget, &scratch, updated_, sources, values);
      for (size_t u = 0; u < updated_at_.size(); ++u) columns[changes_.columns[updated_at_[u] - 2]] = detail::Columns(made)[u];
    }
    if (piece.removed) {
      Schema others;
      std::vector<size_t> at;
      std::vector<Column> from;
      for (size_t c = 0; c < columns.size(); ++c) {
        if (changes_.updated[c]) continue;
        others.fields.push_back(table_.schema().fields[c]);
        from.push_back(detail::Columns(old)[c]);
        at.push_back(c);
      }
      const std::vector<Batch> source{detail::MakeBatch(budget, others, old.num_rows(), from)};
      const auto made = detail::MaterializeRows(budget, &scratch, others, source, stay);
      for (size_t c = 0; c < at.size(); ++c) columns[at[c]] = detail::Columns(made)[c];
    }
    return detail::MakeBatch(budget, table_.schema(), piece.rows - piece.removed, columns);
  }

  Batch Unchanged(const std::shared_ptr<detail::QueryBudget>& budget, const Piece& piece) const {
    return detail::MakeBatch(budget, table_.schema(), piece.rows, SliceColumns(table_.batches()[piece.batch], piece.begin));
  }

  Batch NewRows(const std::shared_ptr<detail::QueryBudget>& budget, const Piece& piece) const {
    const auto columns = SliceColumns(changes_.rows.batches()[piece.batch], piece.begin);
    return detail::MakeBatch(budget, table_.schema(), piece.rows, std::span(columns).subspan(2));
  }

 private:
  template <class At>
  Batch Updated(const std::shared_ptr<detail::QueryBudget>& budget, const Batch& batch, const At& at) const {
    std::vector<Column> columns;
    for (const auto c : updated_at_) columns.push_back(detail::Columns(batch)[at(c)]);
    return detail::MakeBatch(budget, updated_, batch.num_rows(), columns);
  }

  const Table& table_;
  const TableChanges& changes_;
  Schema updated_;                  // the columns that get other values
  std::vector<size_t> updated_at_;  // their columns in the changes
};
}  // namespace

Schema SchemaWithPlaces(const Schema& schema) {
  auto out = schema;
  std::string name = "__qx_place";
  while (std::ranges::find(schema.fields, name, &Field::name) != schema.fields.end()) name += "_";
  out.fields.push_back({std::move(name), Type::Int64, false, {}});
  return out;
}

Table WithPlaces(const Table& table, const StatementRunner& run) {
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
  }, 0));
}

Table ApplyChanges(const Table& table, const TableChanges& changes, const StatementRunner& run) {
  const auto old = table.batches();
  std::vector<std::optional<Batch>> batches;
  std::vector<std::pair<size_t, Piece>> pieces;  // to make, each with its place in `batches`
  const auto make = [&](Piece piece) {
    pieces.emplace_back(batches.size(), std::move(piece));
    batches.emplace_back();
  };

  const auto most = rewrite_piece_rows;
  ChangeCursor change(changes.rows);
  std::optional<uint64_t> last;
  uint64_t first = 0;
  for (size_t b = 0; b < old.size(); ++b) {
    const auto rows = old[b].num_rows();
    uint64_t shared = 0;  // the rows from here on have no change yet
    const auto share = [&](uint64_t end) {
      if (shared == 0 && end == rows) batches.push_back(old[b]);
      else if (shared < end) make({.batch = b, .begin = shared, .rows = end - shared});
    };
    for (uint64_t begin = 0; begin < rows; begin += most) {
      Piece piece{.batch = b, .begin = begin, .rows = std::min(most, rows - begin), .first = first + begin};
      for (; !change.AtEnd() && !change.IsNewRow() && change.place() < piece.first + piece.rows; change.Next()) {
        if (last == change.place())
          throw EngineError(ErrorCode::Invalid, "more than one row of the source would change the same row of the table; "
                                                "make the rows of the source unique, or add a condition to ON or WHEN");
        if (!piece.changes) piece.changes = change;
        last = change.place();
        piece.removed += change.Removes();
      }
      if (!piece.changes) continue;
      share(begin);
      shared = begin + piece.rows;
      if (piece.removed < piece.rows) make(std::move(piece));
    }
    share(rows);
    first += rows;
  }
  const auto added = changes.rows.batches();
  if (!change.AtEnd()) {
    if (!change.IsNewRow()) throw EngineError(ErrorCode::Internal, "a change has no row in the table");
    for (auto b = change.batch(), begin = size_t{change.row()}; b < added.size(); ++b, begin = 0)
      if (begin < added[b].num_rows()) make({.batch = b, .begin = begin, .rows = added[b].num_rows() - begin, .added = true});
  }

  // The new version has values of the changes beside the batches that are made here. New rows alone need no copy.
  uint64_t taken = 0;
  if (std::ranges::any_of(pieces, [](const auto& p) { return p.second.changes.has_value(); })) {
    for (const auto& batch : added)
      for (size_t c = 0; c < changes.rows.schema().fields.size(); ++c)
        taken += detail::ColumnRangeBytes(changes.rows.schema().fields[c].type, detail::Columns(batch)[c], 0, batch.num_rows());
  }
  const NewVersion version(table, changes);
  auto made = run.build(pieces.size(), [&](const auto& budget, size_t i) {
    const auto& piece = pieces[i].second;
    if (piece.changes) return version.Changed(budget, piece);
    return piece.added ? version.NewRows(budget, piece) : version.Unchanged(budget, piece);
  }, taken);
  for (size_t i = 0; i < pieces.size(); ++i) batches[pieces[i].first] = std::move(made[i]);
  std::vector<Batch> out;
  for (auto& batch : batches) out.push_back(std::move(*batch));
  return Table::FromBatches(table.schema(), std::move(out));
}
}  // namespace quixote::sql
