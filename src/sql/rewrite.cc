// SPDX-License-Identifier: MIT
#include "sql/rewrite.h"

#include <algorithm>
#include <functional>
#include <numeric>
#include <ranges>
#include <span>
#include <utility>

#include "batch.h"
#include "nested.h"
#include "query.h"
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
  // Goes to the first change at `place` or behind it.
  void SkipTo(uint64_t place) {
    for (; !AtEnd(); ++batch_, row_ = 0) {
      const auto& c = Place();
      const auto* places = reinterpret_cast<const int64_t*>(c.values.data()) + c.offset;
      const auto before = [&](uint64_t row) {
        return (!c.validity.size() || Bit(c.validity, c.offset + row)) && static_cast<uint64_t>(places[row]) < place;
      };
      const auto rows = batches_[batch_].num_rows();
      if (rows && !before(rows - 1)) {
        row_ = *std::ranges::partition_point(std::views::iota(row_, rows), before);
        return;
      }
    }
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

// Some rows of a batch of the new version.
struct Piece {
  size_t batch;          // of the old version, or of the changes for new rows
  uint64_t begin, rows;  // in that batch
  uint64_t first = 0;    // the place of its first row
  // The changes of its rows, if there are any, and the one behind them.
  std::optional<std::pair<ChangeCursor, ChangeCursor>> changes;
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

  // The old rows of a piece with their changes. It can have no row left.
  Batch Changed(const std::shared_ptr<detail::QueryBudget>& budget, const Piece& piece) const {
    const auto& [begin, end] = *piece.changes;
    uint64_t changed = 0, removed = 0, next = piece.first;
    auto last_batch = begin.batch();
    for (auto change = begin; !(change == end); change.Next()) {
      const auto place = change.place();
      if (place + 1 == next)
        throw EngineError(ErrorCode::Invalid, "more than one row of the source would change the same row of the table; "
                                              "make the rows of the source unique, or add a condition to ON or WHEN");
      if (place < next || place >= piece.first + piece.rows) throw EngineError(ErrorCode::Internal, "changes are not in order");
      next = place + 1;
      ++changed;
      removed += change.Removes();
      last_batch = change.batch();
    }
    const Batch& old = table_.batches()[piece.batch];
    const auto rows = piece.rows - removed;
    std::vector<Column> columns = SliceColumns(old, piece.begin);
    detail::BudgetResource scratch(budget);
    if (rows && !updated_.fields.empty()) {
      if (changed == piece.rows && !removed && begin.batch() == last_batch) {
        const auto all = SliceColumns(changes_.rows.batches()[last_batch], begin.row());
        for (const auto c : updated_at_) columns[changes_.columns[c - 2]] = all[c];
      } else {
        // Where the rows of the new batch are: 0 stands for the old batch, and the others for those of the changes.
        std::pmr::vector<detail::SortRow> from(&scratch);
        from.reserve(rows);
        auto change = begin;
        for (uint64_t i = 0; i < piece.rows; ++i) {
          if (change == end || change.place() != piece.first + i) {
            from.push_back({0, piece.begin + i});
            continue;
          }
          if (!change.Removes()) from.push_back({1 + change.batch() - begin.batch(), change.row()});
          change.Next();
        }
        std::vector<Batch> sources{Updated(budget, old, [&](size_t c) { return changes_.columns[c - 2]; })};
        for (auto b = begin.batch(); b <= last_batch; ++b)
          sources.push_back(Updated(budget, changes_.rows.batches()[b], [](size_t c) { return c; }));
        const auto made = detail::MaterializeRows(budget, &scratch, updated_, sources, from);
        for (size_t u = 0; u < updated_at_.size(); ++u) columns[changes_.columns[updated_at_[u] - 2]] = detail::Columns(made)[u];
      }
    }
    if (rows && removed) {
      std::pmr::vector<detail::SortRow> stay(&scratch);
      stay.reserve(rows);
      auto change = begin;
      for (uint64_t i = 0; i < piece.rows; ++i) {
        const bool changes = !(change == end) && change.place() == piece.first + i;
        if (!changes || !change.Removes()) stay.push_back({0, piece.begin + i});
        if (changes) change.Next();
      }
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
    return detail::MakeBatch(budget, table_.schema(), rows, columns);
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
      const auto before = change;
      change.SkipTo(piece.first + piece.rows);
      if (change == before) continue;
      piece.changes.emplace(before, change);
      share(begin);
      shared = begin + piece.rows;
      make(std::move(piece));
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
  std::vector<bool> small(batches.size());  // whether the statement left only a few rows of it
  for (size_t i = 0; i < pieces.size(); ++i) {
    const auto& [at, piece] = pieces[i];
    small[at] = piece.changes && made[i].num_rows() < std::min(piece.rows, most / 16);
    batches[at] = std::move(made[i]);
  }

  // Many batches of a few rows would slow down each query on the table. Neighbors become one.
  std::vector<std::vector<Batch>> runs;
  uint64_t joined = 0;  // the rows of the last run, if small batches can still join it
  for (size_t b = 0; b < batches.size(); ++b) {
    const auto rows = batches[b]->num_rows();
    if (!rows) continue;
    if (small[b] && joined && joined + rows <= most) {
      runs.back().push_back(std::move(*batches[b]));
      joined += rows;
    } else {
      runs.push_back({std::move(*batches[b])});
      joined = small[b] ? rows : 0;
    }
  }
  std::vector<size_t> to_join;
  for (size_t r = 0; r < runs.size(); ++r)
    if (runs[r].size() > 1) to_join.push_back(r);
  auto whole = run.build(to_join.size(), [&](const auto& budget, size_t i) {
    const auto& parts = runs[to_join[i]];
    detail::BudgetResource scratch(budget);
    std::pmr::vector<detail::SortRow> rows(&scratch);
    for (size_t b = 0; b < parts.size(); ++b)
      for (uint64_t row = 0; row < parts[b].num_rows(); ++row) rows.push_back({b, row});
    return detail::MaterializeRows(budget, &scratch, table.schema(), parts, rows);
  }, taken);
  for (size_t i = 0; i < to_join.size(); ++i) runs[to_join[i]] = {std::move(whole[i])};
  std::vector<Batch> out;
  for (auto& batch : runs) out.push_back(std::move(batch.front()));
  return Table::FromBatches(table.schema(), std::move(out));
}

// --- UPDATE, DELETE and MERGE as queries -----------------------------------------

namespace {
constexpr const char* kPlace = "__qx_place";

ExprAst BooleanLiteral(bool value, Position pos) {
  ExprAst out;
  out.kind = ExprKind::Boolean;
  out.pos = pos;
  out.flag = value;
  return out;
}
}  // namespace

ExprAst PhysicalColumn(const std::string& physical, Position pos) {
  ExprAst out;
  out.kind = ExprKind::Column;
  out.pos = pos;
  out.text = out.physical = physical;
  return out;
}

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
    const auto values = ValuesOf(up->assignments, schema, up->pos);
    for (size_t i = 0; i < values.size(); ++i) {
      if (!values[i]) continue;
      // An aggregate or window would change how many rows there are.
      if (ContainsAggregate(*values[i]) || ContainsWindow(*values[i]))
        Fail(values[i]->pos, "UPDATE values cannot use aggregate or window functions; use a scalar subquery");
      out.updated[i] = true;
      out.columns.push_back(i);
    }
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

TargetRows ReadTarget(PlannerState& st, const std::string& name, bool places) {
  TargetRows out{{*st.rewrite_source, {}}, {}};
  out.rows.query = RenameToFresh(st, out.rows.query, name, out.rows.columns);
  if (places) {
    auto& c = out.rows.columns.back();
    out.place = c.physical;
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

std::optional<Query> PlanChanges(PlannerState& st, const StatementAst& stmt, const PreparedChanges& prepared) {
  if (const auto* merge = std::get_if<MergeAst>(&stmt.body)) return PlanMerge(st, *merge, prepared);
  const auto* up = std::get_if<UpdateAst>(&stmt.body);
  const auto& where = up ? up->where : std::get<DeleteAst>(stmt.body).where;
  const auto s = AsChanging(stmt).value();
  auto [rows, place] = ReadTarget(st, s.name, true);
  // Before the SELECT below, so that no name in the condition can mean one of its outputs.
  if (where) {
    RefuseHostCalls(st, *where, "WHERE");
    rows = PlanFromWithPredicates(st, *PlannedTable(std::move(rows), s.pos), Conjuncts(*where));
  }
  // A filter and a projection keep the order of the rows. The joins for a subquery do not, and nobody
  // promises it for a function of the host.
  bool in_order = !st.catalog.functions && !(where && ContainsSubquery(*where));
  std::vector<ExprAst> values;
  if (up) {
    for (const auto* value : ValuesOf(up->assignments, prepared.stored.table.schema(), up->pos)) {
      if (!value) continue;
      in_order = in_order && !ContainsSubquery(*value);
      values.push_back(*value);
      SettleOnNames(st, values.back(), {rows}, {0});
    }
  }
  auto changes = SelectChanges(st, std::move(rows), place, !up, std::move(values), prepared, s.pos);
  return in_order ? changes : SortChanges(changes);
}
}  // namespace quixote::sql
